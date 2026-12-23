use super::{CacheKey, MappedSchedule, Ticks, SYMBOLS, INSTRUMENT_MASK, END_OF_BUCKET, SplitMix64,
            generate_ticks};
use anyhow::{Result, ensure};
use serde::Serialize;
use std::fs;
use std::hint::black_box;
use std::mem::size_of;
use std::path::Path;
use std::time::Instant;

const PERIODS: [u32; 8] = [10, 20, 30, 50, 75, 100, 150, 200];
const RSI_ALPHA: f64 = 1.0 / 14.0;
const RSI_READY: u8 = 15;

#[derive(Clone, Copy)]
struct RsiState { previous: f64, gain: f64, loss: f64, seen: u8 }

impl RsiState {
    const fn new() -> Self { Self { previous: 0.0, gain: 0.0, loss: 0.0, seen: 0 } }

    #[inline(always)]
    fn update(&mut self, price: f64) -> f64 {
        if self.seen == 0 {
            self.previous = price;
            self.seen = 1;
            return f64::NAN;
        }
        let change = price - self.previous;
        self.previous = price;
        let gain = change.max(0.0);
        let loss = (-change).max(0.0);
        if self.seen < RSI_READY {
            self.gain += gain * RSI_ALPHA;
            self.loss += loss * RSI_ALPHA;
            self.seen += 1;
            if self.seen < RSI_READY { return f64::NAN; }
        } else {
            self.gain += (gain - self.gain) * RSI_ALPHA;
            self.loss += (loss - self.loss) * RSI_ALPHA;
        }
        let total = self.gain + self.loss;
        if total == 0.0 { 50.0 } else { 100.0 * self.gain / total }
    }
}

#[repr(C, align(32))]
struct Parameters<const P: usize>([f64; P]);

impl<const P: usize> Parameters<P> {
    fn new() -> Self {
        let periods: [u32; P] = if P == 2 {
            std::array::from_fn(|i| [20, 50][i])
        } else {
            std::array::from_fn(|i| PERIODS[i])
        };
        Self(periods.map(|period| 2.0 / (period as f64 + 1.0)))
    }
}

#[derive(Clone, Copy)]
struct Output<const P: usize> { emas: [f64; P], rsi: f64 }

trait Update<const P: usize> {
    fn update(&mut self, instrument: usize, price: f64) -> Output<P>;
}

#[repr(C, align(32))]
#[derive(Clone, Copy)]
struct InstrumentState<const P: usize> { emas: [f64; P], rsi: RsiState }

impl<const P: usize> InstrumentState<P> {
    const fn new() -> Self { Self { emas: [0.0; P], rsi: RsiState::new() } }
}

struct InstrumentLocal<const P: usize, const SIMD: bool> {
    states: [InstrumentState<P>; SYMBOLS],
    alpha: Parameters<P>,
}

impl<const P: usize, const SIMD: bool> InstrumentLocal<P, SIMD> {
    fn new() -> Self {
        assert!(!SIMD || P % 4 == 0);
        Self { states: [InstrumentState::new(); SYMBOLS], alpha: Parameters::new() }
    }
}

impl<const P: usize, const SIMD: bool> Update<P> for InstrumentLocal<P, SIMD> {
    #[inline(always)]
    fn update(&mut self, instrument: usize, price: f64) -> Output<P> {
        let state = &mut self.states[instrument];
        if state.rsi.seen == 0 {
            state.emas.fill(price);
        } else if SIMD {
            // Only instantiated with eight EMA parameters on the AVX2 VM.
            unsafe { update_ema_avx2(&mut state.emas, &self.alpha, price) };
        } else {
            for (ema, alpha) in state.emas.iter_mut().zip(&self.alpha.0) {
                *ema += (price - *ema) * alpha;
            }
        }
        Output { emas: state.emas, rsi: state.rsi.update(price) }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn update_ema_avx2<const P: usize>(state: &mut [f64; P], alpha: &Parameters<P>, price: f64) {
    use std::arch::x86_64::*;
    let price = _mm256_set1_pd(price);
    for offset in (0..P).step_by(4) {
        // Both arrays are 32-byte aligned and P is divisible by four.
        unsafe {
            let previous = _mm256_load_pd(state.as_ptr().add(offset));
            let weight = _mm256_load_pd(alpha.0.as_ptr().add(offset));
            let next = _mm256_add_pd(previous, _mm256_mul_pd(_mm256_sub_pd(price, previous), weight));
            _mm256_store_pd(state.as_mut_ptr().add(offset), next);
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
unsafe fn update_ema_avx2<const P: usize>(state: &mut [f64; P], alpha: &Parameters<P>, price: f64) {
    for (value, weight) in state.iter_mut().zip(&alpha.0) { *value += (price - *value) * weight; }
}

// EMA parameter-major arrays emphasize cross-instrument processing while the
// instrument-local layout keeps the touched EMA states adjacent for sparse ticks.
struct ParameterMajor<const P: usize> {
    emas: [[f64; SYMBOLS]; P],
    rsi: [RsiState; SYMBOLS],
    alpha: Parameters<P>,
}

impl<const P: usize> ParameterMajor<P> {
    fn new() -> Self { Self { emas: [[0.0; SYMBOLS]; P], rsi: [RsiState::new(); SYMBOLS], alpha: Parameters::new() } }
}

impl<const P: usize> Update<P> for ParameterMajor<P> {
    #[inline(always)]
    fn update(&mut self, instrument: usize, price: f64) -> Output<P> {
        let first = self.rsi[instrument].seen == 0;
        let mut outputs = [0.0; P];
        for (parameter, output) in outputs.iter_mut().enumerate() {
            let ema = &mut self.emas[parameter][instrument];
            if first { *ema = price; } else { *ema += (price - *ema) * self.alpha.0[parameter]; }
            *output = *ema;
        }
        Output { emas: outputs, rsi: self.rsi[instrument].update(price) }
    }
}

pub(super) fn generate_prices(ticks: &Ticks) -> Vec<Vec<f64>> {
    ticks.iter().enumerate().map(|(instrument, events)| {
        let mut generator = SplitMix64(0x925A_2026_1221_0000 ^ instrument as u64);
        let mut price = 100_000 + instrument as i64 * 1000;
        (0..events.len()).map(|_| {
            price = (price + (generator.next() % 7) as i64 - 3).max(1);
            price as f64 / 100.0
        }).collect()
    }).collect()
}

fn equivalent<const P: usize>(reference: Output<P>, actual: Output<P>) -> bool {
    reference.emas.iter().zip(actual.emas).all(|(&a, b)| a == b) &&
        (reference.rsi == actual.rsi || (reference.rsi.is_nan() && actual.rsi.is_nan()))
}

fn validate<const P: usize>(entries: &[u8], prices: &[Vec<f64>], vectorized: bool) -> Result<()> {
    let mut local = InstrumentLocal::<P, false>::new();
    let mut global = ParameterMajor::<P>::new();
    let mut simd = InstrumentLocal::<P, true>::new_if_supported(vectorized);
    let mut cursors = [0_usize; SYMBOLS];
    for &entry in entries {
        let instrument = (entry & INSTRUMENT_MASK) as usize;
        let price = prices[instrument][cursors[instrument]];
        let expected = local.update(instrument, price);
        ensure!(equivalent(expected, global.update(instrument, price)), "Indicator layout changed results");
        if let Some(simd) = simd.as_mut() {
            ensure!(equivalent(expected, simd.update(instrument, price)), "SIMD changed indicator results");
        }
        cursors[instrument] += 1;
    }
    Ok(())
}

impl<const P: usize> InstrumentLocal<P, true> {
    fn new_if_supported(enabled: bool) -> Option<Self> {
        if enabled { Some(Self::new()) } else { None }
    }
}

fn replay<const P: usize>(entries: &[u8], ticks: &Ticks, prices: &[Vec<f64>], mut kernel: impl Update<P>) -> f64 {
    let mut cursors = [0_usize; SYMBOLS];
    let mut begin_bucket = true;
    let mut timestamp = 0;
    let started = Instant::now();
    for &entry in entries {
        let instrument = (entry & INSTRUMENT_MASK) as usize;
        let row = cursors[instrument];
        if begin_bucket { timestamp = ticks[instrument][row]; }
        let end_bucket = entry & END_OF_BUCKET != 0;
        let price = prices[instrument][row];
        let result = kernel.update(instrument, price);
        // Materialize the current event's fields and indicator values in the
        // reusable payload of the producer. No look-ahead or actual socket I/O.
        black_box((timestamp, instrument, row, price, result.emas, result.rsi, end_bucket));
        cursors[instrument] += 1;
        begin_bucket = end_bucket;
    }
    let elapsed = started.elapsed().as_secs_f64();
    assert!(begin_bucket && cursors.iter().zip(ticks).all(|(&row, stream)| row == stream.len()));
    elapsed
}

#[derive(Serialize)]
struct Measurement { method: &'static str, emas: usize, seconds: f64, state_bytes: usize }

#[derive(Serialize)]
struct Report { events: usize, buckets: usize, synthetic_price_bytes: usize, measurements: Vec<Measurement> }

const MODES: [&str; 5] = ["local2", "parameter_major2", "local8", "parameter_major8", "local8_simd"];

fn measure(method: &str, entries: &[u8], ticks: &Ticks, prices: &[Vec<f64>]) -> Measurement {
    let (seconds, emas, state_bytes, method) = match method {
        "local2" => (replay(entries, ticks, prices, InstrumentLocal::<2, false>::new()), 2,
                     size_of::<InstrumentLocal<2, false>>(), "local_scalar"),
        "parameter_major2" => (replay(entries, ticks, prices, ParameterMajor::<2>::new()), 2,
                               size_of::<ParameterMajor<2>>(), "parameter_major_scalar"),
        "local8" => (replay(entries, ticks, prices, InstrumentLocal::<8, false>::new()), 8,
                     size_of::<InstrumentLocal<8, false>>(), "local_scalar"),
        "parameter_major8" => (replay(entries, ticks, prices, ParameterMajor::<8>::new()), 8,
                               size_of::<ParameterMajor<8>>(), "parameter_major_scalar"),
        "local8_simd" => (replay(entries, ticks, prices, InstrumentLocal::<8, true>::new()), 8,
                          size_of::<InstrumentLocal<8, true>>(), "local_avx2"),
        _ => unreachable!(),
    };
    Measurement { method, emas, seconds, state_bytes }
}

pub(super) fn run(directory: &Path, total: usize, report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    #[cfg(target_arch = "x86_64")]
    ensure!(std::is_x86_feature_detected!("avx2"), "AVX2 is required for comparison");
    let key = CacheKey::new(total);
    let ticks = generate_ticks(total);
    let prices = generate_prices(&ticks);
    let cache = MappedSchedule::open(&key.path(directory), &key)?;
    let entries = cache.entries();
    validate::<2>(entries, &prices, false)?;
    validate::<8>(entries, &prices, true)?;
    println!("Validated every event's EMA and RSI output across layouts and SIMD ({} events)", total);
    let mut measurements = Vec::new();
    for round in 0..5 {
        for position in 0..MODES.len() {
            let mode = MODES[(round + position) % MODES.len()];
            let measurement = measure(mode, entries, &ticks, &prices);
            println!("Round {} | {mode} | {:.3}ms", round + 1, measurement.seconds * 1000.0);
            measurements.push(measurement);
        }
    }
    let output = Report { events: total, buckets: cache.header.sequence.buckets,
                          synthetic_price_bytes: total * size_of::<f64>(), measurements };
    fs::write(report, serde_json::to_string_pretty(&output)?)?;
    println!("Report: {}", report.display());
    Ok(())
}
