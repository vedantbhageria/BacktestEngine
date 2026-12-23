use anyhow::{Context, Result, ensure};
use arrow_array::Int64Array;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde::Serialize;
use std::fs::{self, File};
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

const INSTRUMENTS: usize = 100;
const SCALE: f64 = 100_000_000.0;
const FAST_ALPHA: f64 = 2.0 / 21.0;
const SLOW_ALPHA: f64 = 2.0 / 51.0;
const RSI_ALPHA: f64 = 1.0 / 14.0;
const READY: u8 = 15; // First close plus 14 price changes.

#[repr(C, align(32))]
#[derive(Clone, Copy)]
struct Lanes([f64; INSTRUMENTS]);

impl Lanes {
    fn zero() -> Self { Self([0.0; INSTRUMENTS]) }
}

struct IndicatorEngine {
    previous_close: Lanes,
    ema20: Lanes,
    ema50: Lanes,
    average_gain: Lanes,
    average_loss: Lanes,
    rsi14: Lanes,
    seen: [u8; INSTRUMENTS],
    ready: usize,
}

// A queue slot owns the values from this particular timestamp. It never aliases
// the mutable calculation state that will be used for the next event.
#[repr(C)]
struct IndicatorSnapshot {
    ema20: Lanes,
    ema50: Lanes,
    rsi14: Lanes,
}

impl IndicatorEngine {
    fn new() -> Self {
        Self { previous_close: Lanes::zero(), ema20: Lanes::zero(), ema50: Lanes::zero(),
               average_gain: Lanes::zero(), average_loss: Lanes::zero(),
               rsi14: Lanes([f64::NAN; INSTRUMENTS]), seen: [0; INSTRUMENTS], ready: 0 }
    }

    fn snapshot(&self) -> IndicatorSnapshot {
        IndicatorSnapshot { ema20: self.ema20, ema50: self.ema50, rsi14: self.rsi14 }
    }

    #[inline(always)]
    fn rsi(gain: f64, loss: f64) -> f64 {
        let sum = gain + loss;
        if sum == 0.0 { 50.0 } else { 100.0 * gain / sum }
    }

    #[inline(always)]
    fn update_steady(&mut self, instrument: usize, price: f64) {
        let delta = price - self.previous_close.0[instrument];
        let gain = delta.max(0.0);
        let loss = (-delta).max(0.0);
        self.ema20.0[instrument] += (price - self.ema20.0[instrument]) * FAST_ALPHA;
        self.ema50.0[instrument] += (price - self.ema50.0[instrument]) * SLOW_ALPHA;
        self.average_gain.0[instrument] += (gain - self.average_gain.0[instrument]) * RSI_ALPHA;
        self.average_loss.0[instrument] += (loss - self.average_loss.0[instrument]) * RSI_ALPHA;
        self.rsi14.0[instrument] = Self::rsi(self.average_gain.0[instrument], self.average_loss.0[instrument]);
        self.previous_close.0[instrument] = price;
    }

    // Used for sparse live/tick buckets. One instrument update at a time,
    // including its individual initialization and warm-up state.
    fn update_one(&mut self, instrument: usize, price: f64) {
        let seen = self.seen[instrument];
        if seen == READY {
            self.update_steady(instrument, price);
            return;
        }
        if seen == 0 {
            self.previous_close.0[instrument] = price;
            self.ema20.0[instrument] = price;
            self.ema50.0[instrument] = price;
            self.seen[instrument] = 1;
            return;
        }
        let delta = price - self.previous_close.0[instrument];
        self.ema20.0[instrument] += (price - self.ema20.0[instrument]) * FAST_ALPHA;
        self.ema50.0[instrument] += (price - self.ema50.0[instrument]) * SLOW_ALPHA;
        self.average_gain.0[instrument] += delta.max(0.0) * RSI_ALPHA;
        self.average_loss.0[instrument] += (-delta).max(0.0) * RSI_ALPHA;
        self.previous_close.0[instrument] = price;
        self.seen[instrument] += 1;
        if self.seen[instrument] == READY {
            self.rsi14.0[instrument] = Self::rsi(self.average_gain.0[instrument], self.average_loss.0[instrument]);
            self.ready += 1;
        }
    }

    fn update_scalar(&mut self, prices: &Lanes) {
        if self.ready == INSTRUMENTS {
            for (instrument, &price) in prices.0.iter().enumerate() { self.update_steady(instrument, price); }
        } else {
            for (instrument, &price) in prices.0.iter().enumerate() { self.update_one(instrument, price); }
        }
    }

    fn update_simd(&mut self, prices: &Lanes) {
        #[cfg(target_arch = "x86_64")]
        if self.ready == INSTRUMENTS && std::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 is present, each state array and input batch is 32-byte
            // aligned, and all loads/stores stay within the 100-instrument arrays.
            unsafe { self.update_avx2(prices) };
            return;
        }
        self.update_scalar(prices);
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn update_avx2(&mut self, prices: &Lanes) {
        use std::arch::x86_64::*;
        let zero = _mm256_setzero_pd();
        let fast_alpha = _mm256_set1_pd(FAST_ALPHA);
        let slow_alpha = _mm256_set1_pd(SLOW_ALPHA);
        let rsi_alpha = _mm256_set1_pd(RSI_ALPHA);
        let hundred = _mm256_set1_pd(100.0);
        let fifty = _mm256_set1_pd(50.0);

        for i in (0..INSTRUMENTS).step_by(4) {
            unsafe {
                let price = _mm256_load_pd(prices.0.as_ptr().add(i));
                let previous = _mm256_load_pd(self.previous_close.0.as_ptr().add(i));
                let fast = _mm256_load_pd(self.ema20.0.as_ptr().add(i));
                let slow = _mm256_load_pd(self.ema50.0.as_ptr().add(i));
                let avg_gain = _mm256_load_pd(self.average_gain.0.as_ptr().add(i));
                let avg_loss = _mm256_load_pd(self.average_loss.0.as_ptr().add(i));

                let delta = _mm256_sub_pd(price, previous);
                let gain = _mm256_max_pd(delta, zero);
                let loss = _mm256_max_pd(_mm256_sub_pd(zero, delta), zero);
                let fast = _mm256_add_pd(fast, _mm256_mul_pd(_mm256_sub_pd(price, fast), fast_alpha));
                let slow = _mm256_add_pd(slow, _mm256_mul_pd(_mm256_sub_pd(price, slow), slow_alpha));
                let avg_gain = _mm256_add_pd(avg_gain, _mm256_mul_pd(_mm256_sub_pd(gain, avg_gain), rsi_alpha));
                let avg_loss = _mm256_add_pd(avg_loss, _mm256_mul_pd(_mm256_sub_pd(loss, avg_loss), rsi_alpha));
                let total = _mm256_add_pd(avg_gain, avg_loss);
                let is_zero = _mm256_cmp_pd::<_CMP_EQ_OQ>(total, zero);
                let safe_total = _mm256_blendv_pd(total, _mm256_set1_pd(1.0), is_zero);
                let rsi = _mm256_blendv_pd(_mm256_div_pd(_mm256_mul_pd(hundred, avg_gain), safe_total), fifty, is_zero);

                _mm256_store_pd(self.previous_close.0.as_mut_ptr().add(i), price);
                _mm256_store_pd(self.ema20.0.as_mut_ptr().add(i), fast);
                _mm256_store_pd(self.ema50.0.as_mut_ptr().add(i), slow);
                _mm256_store_pd(self.average_gain.0.as_mut_ptr().add(i), avg_gain);
                _mm256_store_pd(self.average_loss.0.as_mut_ptr().add(i), avg_loss);
                _mm256_store_pd(self.rsi14.0.as_mut_ptr().add(i), rsi);
            }
        }
    }
}

fn read_closes(directory: &Path) -> Result<Vec<Vec<f64>>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("parquet") { paths.push(path); }
    }
    paths.sort();
    ensure!(paths.len() == INSTRUMENTS, "Expected 100 instruments");
    let mut closes = Vec::new();
    let mut common_grid = None;
    for path in paths {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?;
        let metadata = builder.schema().metadata();
        let bases: Vec<i64> = serde_json::from_str(metadata.get("row_group_bases_ms").context("Missing row-group bases")?)?;
        ensure!(metadata.get("bar_interval_ms").context("Missing interval")? == "60000", "Expected minute bars");
        let counts: Vec<i64> = builder.metadata().row_groups().iter().map(|group| group.num_rows()).collect();
        let grid = (bases, counts);
        if let Some(reference) = &common_grid {
            ensure!(reference == &grid, "Calendar grid differs for {}", path.display());
        } else {
            common_grid = Some(grid);
        }
        let price_index = builder.schema().index_of("close")?;
        let projected = ProjectionMask::leaves(builder.parquet_schema(), [price_index]);
        let count = builder.metadata().file_metadata().num_rows() as usize;
        let mut prices = Vec::with_capacity(count);
        let reader = builder.with_projection(projected).with_batch_size(32768).build()?;
        for batch in reader {
            let batch = batch?;
            let close = batch.column(0).as_any().downcast_ref::<Int64Array>().context("Expected int64 close prices")?;
            prices.extend(close.values().iter().map(|&value| value as f64 / SCALE));
        }
        ensure!(prices.len() == count, "Missing close prices");
        closes.push(prices);
    }
    Ok(closes)
}

fn time_major(closes: &[Vec<f64>]) -> Vec<Lanes> {
    let mut rows = vec![Lanes::zero(); closes[0].len()];
    // Tile the transpose so the current section of the time-major output and
    // matching symbol-major input columns fit in the processor's cache.
    for (tile_index, tile) in rows.chunks_mut(256).enumerate() {
        let start = tile_index * 256;
        let end = start + tile.len();
        for (instrument, column) in closes.iter().enumerate() {
            for (destination, &price) in tile.iter_mut().zip(&column[start..end]) {
                destination.0[instrument] = price;
            }
        }
    }
    rows
}

fn gather(closes: &[Vec<f64>], row: usize) -> Lanes {
    let mut batch = Lanes::zero();
    for (instrument, column) in closes.iter().enumerate() { batch.0[instrument] = column[row]; }
    batch
}

fn validate(rows: &[Lanes]) -> Result<f64> {
    let mut reference = IndicatorEngine::new();
    let mut vectorized = IndicatorEngine::new();
    let mut maximum_error = 0.0_f64;
    for prices in rows {
        // A series of individual updates is the sparse/live reference path.
        for (instrument, &price) in prices.0.iter().enumerate() { reference.update_one(instrument, price); }
        vectorized.update_simd(prices);
        for (actual, expected) in [(&vectorized.ema20, &reference.ema20),
                                   (&vectorized.ema50, &reference.ema50),
                                   (&vectorized.rsi14, &reference.rsi14)] {
            for (&actual, &expected) in actual.0.iter().zip(&expected.0) {
                if expected.is_nan() { ensure!(actual.is_nan(), "Warmup mismatch"); continue; }
                let error = (actual - expected).abs();
                ensure!(error <= 1e-12 * expected.abs().max(1.0), "Incremental indicator results differ");
                maximum_error = maximum_error.max(error);
            }
        }
    }
    Ok(maximum_error)
}

const MODES: [&str; 4] = ["scalar_gather", "avx2_gather", "scalar_contiguous", "avx2_contiguous"];

fn run(mode: &str, closes: &[Vec<f64>], rows: &[Lanes]) -> (f64, IndicatorSnapshot) {
    let mut engine = IndicatorEngine::new();
    let gather_input = mode.ends_with("gather");
    let use_simd = mode.starts_with("avx2");
    let started = Instant::now();
    for (index, contiguous) in rows.iter().enumerate() {
        // Process precisely one current timestamp. No indicator computation is
        // performed for future rows, irrespective of the input layout.
        let gathered;
        let prices = if gather_input { gathered = gather(closes, index); &gathered } else { contiguous };
        if use_simd { engine.update_simd(black_box(prices)); } else { engine.update_scalar(black_box(prices)); }
        // Model copying these outputs into the next reusable FIFO payload slot.
        let snapshot = engine.snapshot();
        black_box(&snapshot.ema20);
        black_box(&snapshot.ema50);
        black_box(&snapshot.rsi14);
    }
    (started.elapsed().as_secs_f64(), engine.snapshot())
}

#[derive(Serialize)]
struct Measurement { mode: String, seconds: f64 }

#[derive(Serialize)]
struct Report {
    instruments: usize,
    timestamps: usize,
    bars: usize,
    indicators: [&'static str; 3],
    close_load_seconds: f64,
    transpose_seconds: f64,
    close_layout_bytes: usize,
    maximum_absolute_error: f64,
    measurements: Vec<Measurement>,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(args.len() == 3, "Usage: indicator_simd DATASET_DIR REPORT_PATH");
    let report_path = Path::new(&args[2]);
    ensure!(!report_path.exists(), "Report already exists");
    #[cfg(target_arch = "x86_64")]
    ensure!(std::is_x86_feature_detected!("avx2"), "AVX2 is required for this comparison");
    let started = Instant::now();
    let closes = read_closes(Path::new(&args[1]))?;
    let close_load_seconds = started.elapsed().as_secs_f64();
    let started = Instant::now();
    let rows = time_major(&closes);
    let transpose_seconds = started.elapsed().as_secs_f64();
    ensure!(rows.len() == 131_040, "Unexpected minute grid length");
    let maximum_absolute_error = validate(&rows)?;
    println!("Validated all {} incremental timestamp batches against individual updates (max absolute error {maximum_absolute_error})", rows.len());

    let mut measurements = Vec::new();
    for round in 0..5 {
        for position in 0..MODES.len() {
            let mode = MODES[(position + round) % MODES.len()];
            let (seconds, result) = run(mode, &closes, &rows);
            black_box(result);
            println!("Round {} | {mode} | {:.3}ms", round + 1, seconds * 1000.0);
            measurements.push(Measurement { mode: mode.to_string(), seconds });
        }
    }
    let report = Report { instruments: INSTRUMENTS, timestamps: rows.len(), bars: rows.len() * INSTRUMENTS,
                          indicators: ["EMA20", "EMA50", "Wilder RSI14"], close_load_seconds, transpose_seconds,
                          close_layout_bytes: rows.len() * std::mem::size_of::<Lanes>(), maximum_absolute_error, measurements };
    fs::write(report_path, serde_json::to_string_pretty(&report)?)?;
    println!("Report: {}", report_path.display());
    Ok(())
}
