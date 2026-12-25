use anyhow::{Context, Result, ensure};
use arrow_array::{Int64Array, UInt32Array, UInt64Array};
use backtest_engine::history::{Bar, BarHistory, HistoryColumns};
use backtest_engine::dense::{AlignedPrices, DensePriceIndicators};
use backtest_engine::indicator_plan::{IndicatorPlan, IndicatorRequest, IndicatorSpec, IndicatorUsage, IndicatorValue, InstrumentIndicators};
use backtest_engine::event_engine::{CentralEventEngine, EngineStats, IndicatorProducer, Strategy, EnrichedBar, SnapshotBatch, SnapshotBlockProducer, SnapshotView, DEFAULT_EVENT_QUEUE_CAPACITY, event_channel};
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
use backtest_engine::order::OrderActions;
use backtest_engine::spsc;
use backtest_engine::indicators::{Atr, BollingerBands, Ema, Rsi, Sma, bar_vwap, bollinger_bands, cross_above,
    highest, lowest, rate_of_change, simple_moving_average, weighted_moving_average, weighted_sum};
use backtest_engine::rolling::{RollingBarIndicators, RollingBarValues, RollingBarVwap, RollingBollingerBands, RollingExtrema, WeightedMovingAverage};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde::Serialize;
use std::fs::{self, File};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Instant;

#[path = "../../../market_state_layout.rs"]
mod market_state_layout;
#[path = "../../../execution_replay.rs"]
mod execution_replay;
use execution_replay::full_plan;

const SYMBOLS: usize = 100;
const ROWS: usize = 131_040;
const INTERVAL: i64 = 60_000;
const SCALE: f64 = 100_000_000.0;
const LOOKBACK: usize = 100;
const HISTORY_CAPACITY: usize = LOOKBACK + 1;
const MODES: [&str; 4] = ["ring_only", "incremental", "all_functions", "rolling_functions"];

fn n(value: usize) -> NonZeroUsize { NonZeroUsize::new(value).unwrap() }

struct Columns {
    symbol: String,
    open: Vec<f64>, high: Vec<f64>, low: Vec<f64>, close: Vec<f64>, volume: Vec<f64>,
}

#[derive(Clone, Copy, Default)]
struct PackedBar { open: f64, high: f64, low: f64, close: f64, volume: f64 }

impl PackedBar {
    #[inline]
    fn bar(self, timestamp_ns: i64) -> Bar {
        Bar { timestamp_ns, open: self.open, high: self.high, low: self.low, close: self.close, volume: self.volume }
    }
}

fn pack_dense_batches(symbols: &[Columns]) -> Vec<PackedBar> {
    let mut packed = vec![PackedBar::default(); ROWS * SYMBOLS];
    // Cache-sized transpose of the input columns. This changes data layout,
    // while the indicator engine still consumes one current timestamp at a time.
    for tile_start in (0..ROWS).step_by(32) {
        let tile_end = (tile_start + 32).min(ROWS);
        for (id, columns) in symbols.iter().enumerate() {
            for row in tile_start..tile_end {
                let bar = columns.bar(row, 0);
                packed[row * SYMBOLS + id] = PackedBar { open: bar.open, high: bar.high, low: bar.low,
                                                         close: bar.close, volume: bar.volume };
            }
        }
    }
    packed
}

struct MinuteStateReplay<'a> {
    start_ms: i64,
    packed: &'a [PackedBar],
    include_opens: bool,
}

impl market_state_layout::Replay for MinuteStateReplay<'_> {
    fn replay<L: market_state_layout::Layout>(&self, state: &mut L, workload: market_state_layout::Workload)
        -> market_state_layout::ReplayResult
    {
        use market_state_layout::{BarState, PriceField, ReplayResult, bar_checksum};
        let mut local_checksum = 0_u64;
        let mut scan_checksum = 0_u64;
        for (row, batch) in self.packed.chunks_exact(SYMBOLS).enumerate() {
            let timestamp_ns = (self.start_ms + (row as i64 + 1) * INTERVAL) * 1_000_000;
            for (id, bar) in batch.iter().enumerate() {
                state.update_bar(id, BarState {
                    timestamp_ns, open: bar.open, high: bar.high, low: bar.low, close: bar.close, volume: bar.volume,
                }, (row + 1) as u64);
            }
            // Make the completed timestamp state observable before strategy reads.
            let current = black_box(&*state);
            for id in 0..SYMBOLS {
                let (bar, snapshot) = current.bar(id);
                local_checksum = local_checksum.wrapping_add(bar_checksum(bar, snapshot).rotate_left(id as u32 % 64));
            }
            if workload.scan() {
                scan_checksum = scan_checksum.wrapping_add(current.count_above(PriceField::Close, 100.0) as u64);
            }
        }
        ReplayResult { events: self.packed.len(), timestamps: self.packed.len() / SYMBOLS, local_checksum, scan_checksum }
    }
}

impl execution_replay::Feed for MinuteStateReplay<'_> {
    fn max_batch_events(&self) -> usize { SYMBOLS }
    fn events(&self) -> usize { self.packed.len() + self.opening_events() }
    fn timestamps(&self) -> usize { self.packed.len() / SYMBOLS + self.opening_batches() }
    fn opening_events(&self) -> usize { if self.include_opens { self.packed.len() } else { 0 } }
    fn opening_batches(&self) -> usize { self.opening_events() / SYMBOLS }
    fn produce(&self, producer: &mut IndicatorProducer, tx: &mut SnapshotBlockProducer) -> Result<()> {
        execution_replay::Scheduled::drive(self, producer, tx)
    }
}

impl execution_replay::Scheduled for MinuteStateReplay<'_> {
    fn drive(&self, producer: &mut IndicatorProducer, tx: &mut impl execution_replay::Output) -> Result<()> {
        let timestamps = execution_replay::Feed::timestamps(self);
        let mut index = 0;
        while index < timestamps {
            tx.publish(|block| {
                for _ in 0..block.capacity() {
                    if index == timestamps { break; }
                    let row = if self.include_opens { index / 2 } else { index };
                    let batch = &self.packed[row * SYMBOLS..(row + 1) * SYMBOLS];
                    let start_ns = (self.start_ms + row as i64 * INTERVAL) * 1_000_000;
                    if self.include_opens && index % 2 == 0 {
                        let input = batch.iter().enumerate().map(|(id, raw)| (InstrumentId::new(0, id as u32), raw.open));
                        block.append(|slot| producer.fill_opens(slot, start_ns, input))?;
                    } else {
                        let close_ns = start_ns + INTERVAL * 1_000_000;
                        let input = batch.iter().enumerate().map(|(id, raw)| (InstrumentId::new(0, id as u32), raw.bar(close_ns)));
                        block.append(|slot| producer.fill_candles(slot, start_ns, close_ns, input))?;
                    }
                    index += 1;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

impl Columns {
    fn new(symbol: String, rows: usize) -> Self {
        Self { symbol, open: Vec::with_capacity(rows), high: Vec::with_capacity(rows), low: Vec::with_capacity(rows),
               close: Vec::with_capacity(rows), volume: Vec::with_capacity(rows) }
    }

    #[inline]
    fn bar(&self, row: usize, timestamp_ns: i64) -> Bar {
        Bar { timestamp_ns, open: self.open[row], high: self.high[row], low: self.low[row],
              close: self.close[row], volume: self.volume[row] }
    }
}

fn load(directory: &Path) -> Result<(i64, Vec<Columns>)> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().and_then(|value| value.to_str()) == Some("parquet") { paths.push(path); }
    }
    paths.sort();
    ensure!(paths.len() == SYMBOLS, "Expected {SYMBOLS} instruments");
    let mut start_ms: Option<i64> = None;
    let mut symbols = Vec::new();
    for path in paths {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?;
        let bases: Vec<i64> = serde_json::from_str(builder.schema().metadata().get("row_group_bases_ms").context("Missing row-group base metadata")?)?;
        ensure!(builder.schema().metadata().get("bar_interval_ms").map(String::as_str) == Some("60000"), "Expected minute bars");
        let groups: Vec<usize> = builder.metadata().row_groups().iter().map(|group| group.num_rows() as usize).collect();
        ensure!(groups.len() == bases.len(), "Row-group metadata count differs");
        let base = *start_ms.get_or_insert(bases[0]);
        let symbol = path.file_stem().and_then(|name| name.to_str()).context("Expected instrument filename")?.to_owned();
        let mut columns = Columns::new(symbol, ROWS);
        for (index, rows) in groups.into_iter().enumerate() {
            ensure!(bases[index] == base + columns.close.len() as i64 * INTERVAL, "Timestamp grid differs from common replay grid");
            let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?
                .with_row_groups(vec![index]).with_batch_size(rows).build()?;
            let batch = reader.next().context("Missing Parquet row group")??;
            ensure!(batch.num_rows() == rows && reader.next().is_none(), "Unexpected row-group boundary");
            let offsets = batch.column(0).as_any().downcast_ref::<UInt32Array>().context("Expected uint32 timestamps")?;
            for (row, &offset) in offsets.values().iter().enumerate() {
                ensure!(offset as i64 == row as i64 * INTERVAL, "Unexpected candle timestamp offset");
            }
            for (column, target) in [(&batch.column(1), &mut columns.open), (&batch.column(2), &mut columns.high),
                                      (&batch.column(3), &mut columns.low), (&batch.column(4), &mut columns.close)] {
                let values = column.as_any().downcast_ref::<Int64Array>().context("Expected int64 prices")?;
                target.extend(values.values().iter().map(|&price| price as f64 / SCALE));
            }
            let volume = batch.column(5).as_any().downcast_ref::<UInt64Array>().context("Expected uint64 volume")?;
            columns.volume.extend(volume.values().iter().map(|&quantity| quantity as f64 / SCALE));
        }
        ensure!(columns.close.len() == ROWS, "Unexpected number of bars");
        symbols.push(columns);
    }
    Ok((start_ms.context("Empty dataset")?, symbols))
}

struct Incremental {
    sma20: Sma,
    ema20: Ema,
    ema50: Ema,
    rsi14: Rsi,
    atr14: Atr,
}

impl Incremental {
    fn new() -> Self {
        Self { sma20: Sma::new(n(20)), ema20: Ema::new(n(20)), ema50: Ema::new(n(50)),
               rsi14: Rsi::new(n(14)), atr14: Atr::new(n(14)) }
    }

    #[inline]
    fn update(&mut self, bar: &Bar) -> (Option<f64>, f64, f64, Option<f64>, Option<f64>, Option<bool>) {
        let old_fast = self.ema20.value();
        let old_slow = self.ema50.value();
        let fast = self.ema20.update(bar.close);
        let slow = self.ema50.update(bar.close);
        let cross = match (old_fast, old_slow) {
            (Some(old_fast), Some(old_slow)) => cross_above(&[old_fast, fast], &[old_slow, slow]),
            _ => None,
        };
        (self.sma20.update(bar.close), fast, slow, self.rsi14.update(bar.close), self.atr14.update(bar), cross)
    }
}

#[derive(Debug)]
struct Lookbacks {
    sma: Option<f64>, weighted_sum: Option<f64>, wma: Option<f64>,
    high: Option<f64>, low: Option<f64>, roc: Option<f64>,
    bands: Option<BollingerBands>, vwap: Option<f64>,
}

impl Lookbacks {
    fn values(&self) -> [Option<f64>; 10] {
        [self.sma, self.weighted_sum, self.wma, self.high, self.low, self.roc,
         self.bands.map(|bands| bands.middle), self.bands.map(|bands| bands.upper),
         self.bands.map(|bands| bands.lower), self.vwap]
    }

    fn from_fused(values: RollingBarValues) -> Self {
        Self { sma: values.bands.map(|bands| bands.middle), weighted_sum: values.weighted_average,
               wma: values.weighted_average, high: values.extrema.map(|value| value.highest),
               low: values.extrema.map(|value| value.lowest), roc: values.rate_of_change,
               bands: values.bands, vwap: values.vwap }
    }
}

fn lookback_functions(history: &BarHistory, weights: &[f64; LOOKBACK]) -> Lookbacks {
    let period = n(LOOKBACK);
    let close = history.close();
    // The outputs are consumed for this event only; no indicator results are
    // computed at future timestamps or retained as an entire historical array.
    Lookbacks { sma: simple_moving_average(close, period), weighted_sum: weighted_sum(close, weights),
                wma: weighted_moving_average(close, period), high: highest(history.high(), period),
                low: lowest(history.low(), period), roc: rate_of_change(close, period),
                bands: bollinger_bands(close, period, 2.0), vwap: bar_vwap(history, period) }
}

struct RollingLookbacks {
    weighted: WeightedMovingAverage,
    extrema: RollingExtrema,
    bands: RollingBollingerBands,
    vwap: RollingBarVwap,
}

impl RollingLookbacks {
    fn new() -> Self {
        Self { weighted: WeightedMovingAverage::new(n(LOOKBACK)), extrema: RollingExtrema::new(n(LOOKBACK)),
               bands: RollingBollingerBands::new(n(LOOKBACK), 2.0).unwrap(), vwap: RollingBarVwap::new(n(LOOKBACK)) }
    }

    #[inline]
    fn update(&mut self, bar: &Bar, history: &BarHistory) -> Lookbacks {
        let wma = self.weighted.update(bar.close);
        let extrema = self.extrema.update(bar.high, bar.low);
        let bands = self.bands.update(bar.close);
        // The benchmark's custom weights are normalized linear weights, so
        // they reuse the WMA. Bollinger's middle is already the rolling SMA.
        Lookbacks { sma: bands.map(|value| value.middle), weighted_sum: wma, wma,
                    high: extrema.map(|value| value.highest), low: extrema.map(|value| value.lowest),
                    roc: rate_of_change(history.close(), n(LOOKBACK)), bands, vwap: self.vwap.update(bar) }
    }
}

fn replay<const INCREMENTAL: bool, const ALL: bool, const ROLLING: bool>(start_ms: i64, symbols: &[Columns]) -> f64 {
    let mut histories: Vec<BarHistory> = (0..SYMBOLS).map(|_| BarHistory::new(n(HISTORY_CAPACITY))).collect();
    let mut indicators: Vec<Incremental> = (0..SYMBOLS).map(|_| Incremental::new()).collect();
    let mut rolling: Vec<RollingLookbacks> = (0..SYMBOLS).map(|_| RollingLookbacks::new()).collect();
    let weights = std::array::from_fn(|i| (i + 1) as f64 / (LOOKBACK * (LOOKBACK + 1) / 2) as f64);
    let started = Instant::now();
    // Exactly one timestamp at a time, with every instrument processed in
    // stable instrument-ID order. There are no worker threads or future values.
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, columns) in symbols.iter().enumerate() {
            let bar = columns.bar(row, timestamp_ns);
            let history = &mut histories[id];
            history.push(bar);
            black_box(&*history);
            if INCREMENTAL { black_box(indicators[id].update(&bar)); }
            if ALL { black_box(lookback_functions(history, &weights)); }
            if ROLLING { black_box(rolling[id].update(&bar, history)); }
        }
    }
    let seconds = started.elapsed().as_secs_f64();
    assert!(histories.iter().all(|history| history.len() == HISTORY_CAPACITY));
    seconds
}

fn replay_packed(start_ms: i64, packed: &[PackedBar]) -> f64 {
    let mut histories: Vec<_> = (0..SYMBOLS).map(|_| BarHistory::new(n(HISTORY_CAPACITY))).collect();
    let mut indicators: Vec<_> = (0..SYMBOLS).map(|_| Incremental::new()).collect();
    let mut rolling: Vec<_> = (0..SYMBOLS).map(|_| RollingLookbacks::new()).collect();
    let started = Instant::now();
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for ((raw, history), (indicators, rolling)) in batch.iter().zip(&mut histories).zip(indicators.iter_mut().zip(&mut rolling)) {
            let bar = raw.bar(timestamp_ns);
            history.push(bar);
            black_box(&*history);
            black_box(indicators.update(&bar));
            black_box(rolling.update(&bar, history));
        }
    }
    started.elapsed().as_secs_f64()
}

fn replay_fused<const SIMD: bool>(start_ms: i64, packed: &[PackedBar]) -> f64 {
    let mut lookbacks: Vec<_> = (0..SYMBOLS).map(|_| RollingBarIndicators::new(n(LOOKBACK), 2.0).unwrap()).collect();
    let mut incremental: Vec<_> = (0..SYMBOLS).map(|_| Incremental::new()).collect();
    let mut dense = DensePriceIndicators::<SYMBOLS>::new(n(20), n(50), n(14));
    let started = Instant::now();
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        if SIMD {
            let prices = AlignedPrices(std::array::from_fn(|i| batch[i].close));
            dense.update(&prices);
        }
        for (id, ((raw, history), incremental)) in batch.iter().zip(&mut lookbacks).zip(&mut incremental).enumerate() {
            let bar = raw.bar(timestamp_ns);
            if SIMD {
                let (fast, slow, rsi, cross) = dense.values(id);
                black_box((incremental.sma20.update(bar.close), fast, slow, rsi, incremental.atr14.update(&bar), cross));
            } else {
                black_box(incremental.update(&bar));
            }
            black_box(Lookbacks::from_fused(history.update(bar)));
            black_box(history.history());
        }
    }
    started.elapsed().as_secs_f64()
}

fn close_bar(price: f64, timestamp_ns: i64) -> Bar {
    Bar { timestamp_ns, close: price, open: 0.0, high: 0.0, low: 0.0, volume: 0.0 }
}

fn replay_selected_history<const ONLY_CLOSE: bool>(start_ms: i64, symbols: &[Columns]) -> f64 {
    let columns = if ONLY_CLOSE { HistoryColumns::CLOSE } else { HistoryColumns::ALL };
    let mut histories: Vec<_> = (0..SYMBOLS).map(|_| BarHistory::with_columns(n(HISTORY_CAPACITY), columns)).collect();
    let started = Instant::now();
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, input) in symbols.iter().enumerate() {
            let bar = if ONLY_CLOSE { close_bar(input.close[row], timestamp_ns) } else { input.bar(row, timestamp_ns) };
            histories[id].push(bar);
            black_box(histories[id].close());
        }
    }
    started.elapsed().as_secs_f64()
}

fn close_plan() -> IndicatorPlan {
    IndicatorPlan::new(vec![
        IndicatorRequest { spec: IndicatorSpec::Ema(n(20)), usage: IndicatorUsage::Strategy },
        IndicatorRequest { spec: IndicatorSpec::Ema(n(50)), usage: IndicatorUsage::Strategy },
        IndicatorRequest { spec: IndicatorSpec::Rsi(n(14)), usage: IndicatorUsage::Optional },
    ]).unwrap()
}

fn replay_full_plan(start_ms: i64, packed: &[PackedBar], rolling_weighted: bool) -> f64 {
    let plan = full_plan(rolling_weighted);
    let mut states: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate()).collect();
    let started = Instant::now();
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (state, raw) in states.iter_mut().zip(batch) {
            black_box(state.update(raw.bar(timestamp_ns)));
        }
    }
    started.elapsed().as_secs_f64()
}

fn replay_full_plan_compact(start_ms: i64, packed: &[PackedBar]) -> f64 {
    let plan = full_plan(false);
    let mut states: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate_compact()).collect();
    let started = Instant::now();
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (state, raw) in states.iter_mut().zip(batch) {
            let frame = state.update(raw.bar(timestamp_ns));
            black_box(frame.scalar_values());
            black_box(frame.scalar_validity());
            black_box(frame.band_values());
            black_box(frame.signal_values());
        }
    }
    started.elapsed().as_secs_f64()
}

fn replay_full_plan_columns(start_ms: i64, symbols: &[Columns]) -> f64 {
    let plan = full_plan(false);
    let mut states: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate()).collect();
    let started = Instant::now();
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (state, columns) in states.iter_mut().zip(symbols) {
            black_box(state.update(columns.bar(row, timestamp_ns)));
        }
    }
    started.elapsed().as_secs_f64()
}

fn same_scalar(expected: Option<f64>, actual: Option<f64>) -> bool {
    match (expected, actual) {
        (Some(a), Some(b)) => (a - b).abs() <= 1e-9 * a.abs().max(1e-5) + 1e-12,
        (None, None) => true,
        _ => false,
    }
}

fn validate_full_plan(start_ms: i64, packed: &[PackedBar]) -> Result<()> {
    let mut plans: Vec<_> = (0..SYMBOLS).map(|_| full_plan(false).instantiate()).collect();
    let mut rolling_plans: Vec<_> = (0..SYMBOLS).map(|_| full_plan(true).instantiate()).collect();
    let mut compact_plans: Vec<_> = (0..SYMBOLS).map(|_| full_plan(false).instantiate_compact()).collect();
    let mut reference: Vec<_> = (0..SYMBOLS).map(|_| Incremental::new()).collect();
    let mut lookbacks: Vec<_> = (0..SYMBOLS).map(|_| RollingBarIndicators::new(n(LOOKBACK), 2.0).unwrap()).collect();
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, raw) in batch.iter().enumerate() {
            let bar = raw.bar(timestamp_ns);
            let (sma, fast, slow, rsi, atr, cross) = reference[id].update(&bar);
            let look = lookbacks[id].update(bar);
            let expected = [(0, sma), (1, Some(fast)), (2, Some(slow)), (3, rsi), (4, atr),
                (6, look.bands.map(|b| b.middle)), (7, look.weighted_average), (8, look.weighted_average),
                (9, look.extrema.map(|x| x.highest)), (10, look.extrema.map(|x| x.lowest)),
                (11, look.rate_of_change), (13, look.vwap)];
            let actual = plans[id].update(bar);
            let rolling = rolling_plans[id].update(bar);
            let compact = compact_plans[id].update(bar);
            for (indicator, &value) in actual.iter().enumerate() {
                ensure!(compact.get(indicator) == Some(value), "Compact fused output differs");
            }
            for (indicator, value) in expected {
                ensure!(same_scalar(value, actual[indicator].as_scalar()) && same_scalar(value, rolling[indicator].as_scalar()),
                        "Indicator {indicator} differs at instrument {id}, row {row}");
            }
            let expected_signal = cross.map_or(IndicatorValue::Unavailable, IndicatorValue::Signal);
            ensure!(actual[5] == expected_signal && rolling[5] == expected_signal, "Crossover differs");
            for observed in [actual[12], rolling[12]] {
                match (look.bands, observed) {
                    (Some(a), IndicatorValue::Bands(b)) => ensure!(same_scalar(Some(a.middle), Some(b.middle)) &&
                        same_scalar(Some(a.upper), Some(b.upper)) && same_scalar(Some(a.lower), Some(b.lower)), "Bands differ"),
                    (None, IndicatorValue::Unavailable) => {},
                    _ => anyhow::bail!("Bollinger warmup differs"),
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PipelineStrategy {
    crossovers: u64,
    checksum: u64,
}

impl Strategy for PipelineStrategy {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {
        for event in view.iter() {
            self.observe(view, event);
        }
    }
}

impl PipelineStrategy {
    #[inline]
    fn observe(&mut self, view: &SnapshotView<'_>, event: EnrichedBar<'_>) {
        self.crossovers += u64::from(event.indicators[5] == IndicatorValue::Signal(true));
        let close = view.close(event.instrument).expect("Updated market price");
        let fast = event.indicators[1].as_scalar().expect("EMA initialized");
        let slow = event.indicators[2].as_scalar().expect("EMA initialized");
        self.checksum = self.checksum.rotate_left(7).wrapping_add(close.to_bits() ^ fast.to_bits().rotate_left(17)
            ^ slow.to_bits().rotate_left(27) ^ u64::from(event.instrument.slot)
            ^ (u64::from(event.instrument.market) << 32) ^ view.timestamp_ns() as u64);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PipelineResult { stats: EngineStats, strategy: PipelineStrategy }

fn run_pipeline(registry: &MarketRegistry, start_ms: i64, packed: &[PackedBar], capacity: Option<usize>) -> Result<(f64, PipelineResult)> {
    let plan = full_plan(false);
    let mut builder = IndicatorProducer::new(&plan, registry);
    let indicators = plan.requests().len();
    let mut engine = CentralEventEngine::new(registry, indicators, PipelineStrategy::default());
    let seconds;

    if let Some(capacity) = capacity {
        let (mut tx, mut rx) = if capacity == DEFAULT_EVENT_QUEUE_CAPACITY {
            event_channel(SYMBOLS, indicators)
        } else {
            spsc::channel(capacity, || SnapshotBatch::new(SYMBOLS, indicators))
                .map_err(|_| anyhow::anyhow!("Invalid SPSC queue capacity"))?
        };
        let started = Instant::now();
        std::thread::scope(|scope| -> Result<()> {
            // The producer owns all indicator histories. The consumer below
            // owns the central market/strategy state. Only queue slots cross
            // the thread boundary.
            let handle = scope.spawn(move || -> Result<()> {
                for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
                    // A minute candle is delivered when it closes.
                    let timestamp_ns = (start_ms + (row as i64 + 1) * INTERVAL) * 1_000_000;
                    let input = batch.iter().enumerate().map(|(id, raw)| (InstrumentId::new(0, id as u32), raw.bar(timestamp_ns)));
                    tx.publish(|slot| builder.fill(slot, timestamp_ns, input))
                        .map_err(|error| anyhow::anyhow!("Producer failed: {error:?}"))?;
                }
                Ok(())
            });
            let consumer_result = loop {
                match rx.receive_mut(|batch| engine.process(batch)) {
                    Some(Ok(())) => {},
                    Some(Err(error)) => break Err(error),
                    None => break Ok(()),
                }
            };
            // Drop before joining so a consumer failure also releases a
            // producer waiting on a full queue.
            drop(rx);
            let producer_result = handle.join().map_err(|_| anyhow::anyhow!("Producer thread panicked"))?;
            consumer_result?;
            producer_result?;
            Ok(())
        })?;
        seconds = started.elapsed().as_secs_f64();
    } else {
        let mut slot = SnapshotBatch::new(SYMBOLS, indicators);
        let started = Instant::now();
        for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
            let timestamp_ns = (start_ms + (row as i64 + 1) * INTERVAL) * 1_000_000;
            let input = batch.iter().enumerate().map(|(id, raw)| (InstrumentId::new(0, id as u32), raw.bar(timestamp_ns)));
            builder.fill(&mut slot, timestamp_ns, input)?;
            engine.process(&mut slot)?;
        }
        seconds = started.elapsed().as_secs_f64();
    }
    let result = PipelineResult { stats: engine.stats(), strategy: *engine.strategy() };
    ensure!(result.stats.events == (ROWS * SYMBOLS) as u64 && result.stats.batches == ROWS as u64, "Incomplete replay");
    Ok((seconds, result))
}

// Validate every indicator value against independent indicator states in a separate
// pass, including warm-up and the recycled snapshots retained by the engine.
struct VerifySnapshots<'a> {
    expected: &'a [PackedBar],
    start_ms: i64,
    row: usize,
    baseline: Vec<InstrumentIndicators>,
}

impl Strategy for VerifySnapshots<'_> {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {
        let timestamp = (self.start_ms + (self.row as i64 + 1) * INTERVAL) * 1_000_000;
        let bars = &self.expected[self.row * SYMBOLS..(self.row + 1) * SYMBOLS];
        assert_eq!(view.timestamp_ns(), timestamp);
        assert_eq!(view.iter().count(), bars.len());
        for ((id, raw), actual) in bars.iter().enumerate().zip(view.iter()) {
            let bar = raw.bar(timestamp);
            let expected = self.baseline[id].update(bar);
            assert_eq!(InstrumentId::new(0, id as u32), actual.instrument);
            assert_eq!(&bar, actual.bar);
            assert_eq!(view.bar(actual.instrument), Some(bar));
            assert_eq!(expected, actual.indicators, "Indicator mismatch at row {} instrument {:?}", self.row, actual.instrument);
            assert_eq!(view.latest_indicators(actual.instrument), Some(actual.indicators));
        }
        self.row += 1;
    }
}

fn validate_snapshots(registry: &MarketRegistry, start_ms: i64, packed: &[PackedBar]) -> Result<()> {
    let plan = full_plan(false);
    let count = plan.requests().len();
    let mut producer = IndicatorProducer::new(&plan, registry);
    let mut engine = CentralEventEngine::new(registry, count, VerifySnapshots {
        expected: packed, start_ms, row: 0, baseline: (0..SYMBOLS).map(|_| plan.instantiate()).collect(),
    });
    let mut slot = SnapshotBatch::new(SYMBOLS, count);
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp = (start_ms + (row as i64 + 1) * INTERVAL) * 1_000_000;
        producer.fill(&mut slot, timestamp, batch.iter().enumerate().map(|(id, raw)| (InstrumentId::new(0, id as u32), raw.bar(timestamp))))?;
        engine.process(&mut slot)?;
    }
    ensure!(engine.strategy().row == ROWS && engine.stats().events == (ROWS * SYMBOLS) as u64, "Incomplete snapshot validation");
    Ok(())
}

fn projected_close_load(directory: &Path, symbols: &[Columns]) -> Result<f64> {
    let plan = close_plan();
    let requested: Vec<_> = plan.input_columns().market_value_columns().collect();
    ensure!(requested == ["close"], "Expected a close-only plan");
    let mut paths = fs::read_dir(directory)?.filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("parquet")).collect::<Vec<_>>();
    paths.sort();
    let started = Instant::now();
    let mut loaded = Vec::new();
    for path in paths {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        let indices = requested.iter().map(|name| builder.schema().index_of(name)).collect::<std::result::Result<Vec<_>, _>>()?;
        let projection = ProjectionMask::leaves(builder.parquet_schema(), indices);
        let mut closes = Vec::with_capacity(ROWS);
        for batch in builder.with_projection(projection).with_batch_size(32768).build()? {
            let batch = batch?;
            ensure!(batch.num_columns() == 1, "Projection returned an unexpected column");
            let close = batch.column(0).as_any().downcast_ref::<Int64Array>().context("Expected close column")?;
            closes.extend(close.values().iter().map(|&value| value as f64 / SCALE));
        }
        loaded.push(closes);
    }
    let seconds = started.elapsed().as_secs_f64();
    ensure!(loaded.len() == symbols.len() && loaded.iter().zip(symbols).all(|(a, b)| a == &b.close),
            "Projected close values differ from the full load");
    Ok(seconds)
}

fn replay_selected_indicators<const PLAN: bool>(start_ms: i64, symbols: &[Columns]) -> f64 {
    let plan = close_plan();
    let mut planned: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate()).collect();
    let mut manual: Vec<_> = (0..SYMBOLS).map(|_| (BarHistory::with_columns(plan.history_capacity(), HistoryColumns::CLOSE), Ema::new(n(20)), Ema::new(n(50)), Rsi::new(n(14)))).collect();
    let started = Instant::now();
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, input) in symbols.iter().enumerate() {
            let price = input.close[row];
            let bar = close_bar(price, timestamp_ns);
            if PLAN { black_box(planned[id].update(bar)); }
            else {
                let (history, fast, slow, rsi) = &mut manual[id];
                history.push(bar);
                black_box((fast.update(price), slow.update(price), rsi.update(price)));
            }
        }
    }
    started.elapsed().as_secs_f64()
}

fn replay_compact_indicators(start_ms: i64, symbols: &[Columns]) -> f64 {
    let plan = close_plan();
    let mut planned: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate_compact()).collect();
    let started = Instant::now();
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, input) in symbols.iter().enumerate() {
            let bar = close_bar(input.close[row], timestamp_ns);
            let frame = planned[id].update(bar);
            black_box(frame.scalar_values());
            black_box(frame.scalar_validity());
        }
    }
    started.elapsed().as_secs_f64()
}

fn validate_dispatch(start_ms: i64, symbols: &[Columns]) -> Result<()> {
    let plan = close_plan();
    let mut grouped: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate()).collect();
    let mut compact: Vec<_> = (0..SYMBOLS).map(|_| plan.instantiate_compact()).collect();
    let mut manual: Vec<_> = (0..SYMBOLS).map(|_| (Ema::new(n(20)), Ema::new(n(50)), Rsi::new(n(14)))).collect();
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, input) in symbols.iter().enumerate() {
            let price = input.close[row];
            let bar = close_bar(price, timestamp_ns);
            let (fast, slow, rsi) = &mut manual[id];
            let expected = [IndicatorValue::Scalar(fast.update(price)), IndicatorValue::Scalar(slow.update(price)),
                            rsi.update(price).map_or(IndicatorValue::Unavailable, IndicatorValue::Scalar)];
            ensure!(grouped[id].update(bar) == expected, "Grouped output differs at instrument {id}, row {row}");
            let frame = compact[id].update(bar);
            for (indicator, expected) in expected.into_iter().enumerate() {
                ensure!(frame.get(indicator) == Some(expected), "Compact output differs at instrument {id}, row {row}, indicator {indicator}");
            }
        }
    }
    Ok(())
}

fn validate_fused(start_ms: i64, packed: &[PackedBar]) -> Result<f64> {
    let mut histories: Vec<_> = (0..SYMBOLS).map(|_| BarHistory::new(n(HISTORY_CAPACITY))).collect();
    let mut original: Vec<_> = (0..SYMBOLS).map(|_| RollingLookbacks::new()).collect();
    let mut fused: Vec<_> = (0..SYMBOLS).map(|_| RollingBarIndicators::new(n(LOOKBACK), 2.0).unwrap()).collect();
    let mut incremental: Vec<_> = (0..SYMBOLS).map(|_| Incremental::new()).collect();
    let mut dense = DensePriceIndicators::<SYMBOLS>::new(n(20), n(50), n(14));
    let mut max_error = 0.0_f64;
    for (row, batch) in packed.chunks_exact(SYMBOLS).enumerate() {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        dense.update(&AlignedPrices(std::array::from_fn(|i| batch[i].close)));
        for (id, raw) in batch.iter().enumerate() {
            let bar = raw.bar(timestamp_ns);
            histories[id].push(bar);
            let reference = original[id].update(&bar, &histories[id]);
            let result = Lookbacks::from_fused(fused[id].update(bar));
            for (expected, actual) in reference.values().into_iter().zip(result.values()) {
                match (expected, actual) {
                    (Some(expected), Some(actual)) => {
                        let scale = expected.abs().max(1e-5);
                        let difference = (expected - actual).abs();
                        ensure!(difference <= 1e-9 * scale + 1e-12, "Fused output differs at row {row}, symbol {id}");
                        max_error = max_error.max(difference / scale);
                    }
                    (None, None) => {},
                    _ => anyhow::bail!("Fused warmup differs at row {row}, symbol {id}"),
                }
            }
            let (_, fast, slow, rsi, _, crossover) = incremental[id].update(&bar);
            ensure!(dense.values(id) == (fast, slow, rsi, crossover), "Dense SIMD output differs at row {row}, symbol {id}");
        }
    }
    Ok(max_error)
}

fn validate_rolling(start_ms: i64, symbols: &[Columns]) -> Result<f64> {
    let mut history: Vec<BarHistory> = (0..SYMBOLS).map(|_| BarHistory::new(n(HISTORY_CAPACITY))).collect();
    let mut rolling: Vec<RollingLookbacks> = (0..SYMBOLS).map(|_| RollingLookbacks::new()).collect();
    let weights = std::array::from_fn(|i| (i + 1) as f64 / (LOOKBACK * (LOOKBACK + 1) / 2) as f64);
    let mut max_error = 0.0_f64;
    for row in 0..ROWS {
        let timestamp_ns = (start_ms + row as i64 * INTERVAL) * 1_000_000;
        for (id, columns) in symbols.iter().enumerate() {
            let bar = columns.bar(row, timestamp_ns);
            history[id].push(bar);
            let reference = lookback_functions(&history[id], &weights);
            let optimized = rolling[id].update(&bar, &history[id]);
            for (index, (expected, actual)) in reference.values().into_iter().zip(optimized.values()).enumerate() {
                match (expected, actual) {
                    (Some(expected), Some(actual)) => {
                        let error = (actual - expected).abs();
                        let scale = expected.abs().max(1e-5);
                        ensure!(error <= 1e-9 * scale + 1e-12,
                                "Rolling value differs at row {row}, symbol {id}, output {index}: {actual} versus {expected}");
                        max_error = max_error.max(error / scale);
                    }
                    (None, None) => {},
                    _ => anyhow::bail!("Warmup differs at row {row}, symbol {id}, output {index}"),
                }
            }
        }
    }
    Ok(max_error)
}

#[derive(Serialize)]
struct Measurement { mode: &'static str, seconds: f64 }

#[derive(Serialize)]
struct Report {
    instruments: usize, timestamps: usize, candles: usize, load_seconds: f64,
    history_capacity: usize, history_value_bytes: usize, maximum_relative_error: f64,
    measurements: Vec<Measurement>,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(args.len() == 3 || (args.len() == 4 && matches!(args[3].as_str(), "profile" | "layout" | "optimize" | "selection" | "plan_profile" | "manual_profile" | "dispatch" | "all_dispatch" | "fused_compare" | "pipeline" | "snapshot_pipeline" | "market_state" | "execution" | "portfolio" | "fifo_blocks" | "queue_wait" | "compare" | "sandbox")),
            "Usage: ring_indicators DATASET_DIR REPORT_PATH [profile|layout|optimize|selection|plan_profile|manual_profile|dispatch|all_dispatch|fused_compare|pipeline|snapshot_pipeline|market_state|execution|portfolio|fifo_blocks|queue_wait|compare|sandbox]");
    let path = Path::new(&args[2]);
    ensure!(!path.exists(), "Report already exists");
    let started = Instant::now();
    let (start, symbols) = load(Path::new(&args[1]))?;
    let load_seconds = started.elapsed().as_secs_f64();
    println!("Loaded and validated {} bars in {:.3}s", ROWS * SYMBOLS, load_seconds);
    if args.get(3).is_some_and(|mode| matches!(mode.as_str(), "execution" | "portfolio" | "fifo_blocks" | "queue_wait" | "compare" | "sandbox")) {
        let packed = pack_dense_batches(&symbols);
        let registry = MarketRegistry::new(vec![MarketDefinition::new("Synthetic crypto", symbols.iter().map(|columns| columns.symbol.clone()).collect())?])?;
        let feed = MinuteStateReplay { start_ms: start, packed: &packed, include_opens: matches!(args[3].as_str(), "sandbox" | "compare") };
        return match args[3].as_str() {
            "portfolio" | "sandbox" => execution_replay::portfolio_benchmark(&feed, &registry, "crypto_1m", path),
            "fifo_blocks" => execution_replay::block_benchmark(&feed, &registry, "crypto_1m", path),
            "compare" => execution_replay::compare(&feed, &registry, "minute_candles", path),
            "queue_wait" => execution_replay::wait_benchmark(&feed, &registry, "crypto_1m", path),
            _ => execution_replay::benchmark(&feed, &registry, "crypto_1m", path),
        };
    }
    if args.get(3).is_some_and(|mode| mode == "market_state") {
        let packed = pack_dense_batches(&symbols);
        return market_state_layout::benchmark(
            &MinuteStateReplay { start_ms: start, packed: &packed, include_opens: false }, "crypto_1m", ROWS * SYMBOLS, ROWS, path,
        );
    }
    if args.get(3).is_some_and(|mode| matches!(mode.as_str(), "pipeline" | "snapshot_pipeline")) {
        let started = Instant::now();
        let packed = pack_dense_batches(&symbols);
        let packing = started.elapsed().as_secs_f64();
        let count = full_plan(false).requests().len();
        let registry = MarketRegistry::new(vec![MarketDefinition::new("Synthetic crypto", symbols.iter().map(|columns| columns.symbol.clone()).collect())?])?;
        let snapshot_slot_bytes = SnapshotBatch::new(SYMBOLS, count).allocated_payload_bytes();
        let engine = CentralEventEngine::new(&registry, count, PipelineStrategy::default());
        let retained_bytes = engine.allocated_snapshot_bytes();
        let market_data_bytes: usize = engine.markets().iter().map(|market| market.market_data_bytes()).sum();
        println!("Snapshot slot bytes {snapshot_slot_bytes}; retained snapshot bytes {retained_bytes}; market column bytes {market_data_bytes}");
        validate_snapshots(&registry, start, &packed)?;
        println!("Verified all {count} indicators and SoA market state across {} candles", ROWS * SYMBOLS);
        let modes = [
            ("single_thread_snapshot", None), ("snapshot_64", Some(DEFAULT_EVENT_QUEUE_CAPACITY)), ("snapshot_256", Some(256)),
        ];
        let mut measurements = Vec::new();
        let mut expected = None;
        for round in 0..3 {
            for position in 0..modes.len() {
                let (mode, capacity) = modes[(round + position) % modes.len()];
                let (seconds, result) = run_pipeline(&registry, start, &packed, capacity)?;
                if let Some(previous) = expected { ensure!(result == previous, "Snapshot replay results differ"); }
                else { expected = Some(result); }
                println!("Round {} | {mode} | {seconds:.3}s | events {} | crossovers {} | checksum {}",
                         round + 1, result.stats.events, result.strategy.crossovers, result.strategy.checksum);
                measurements.push(Measurement { mode, seconds });
            }
        }
        fs::write(path, serde_json::to_string_pretty(&serde_json::json!({
            "candles": ROWS * SYMBOLS, "timestamps": ROWS, "indicators": count,
            "load_seconds": load_seconds, "packing_seconds": packing,
            "default_queue_capacity": DEFAULT_EVENT_QUEUE_CAPACITY,
            "snapshot_slot_bytes": snapshot_slot_bytes, "retained_snapshot_bytes": retained_bytes,
            "market_data_bytes": market_data_bytes,
            "measurements": measurements
        }))?)?;
        return Ok(());
    }
    if args.get(3).is_some_and(|mode| matches!(mode.as_str(), "all_dispatch" | "fused_compare")) {
        let plan = full_plan(false);
        println!("Compiled {} indicators into {} shared rolling windows covering {} indicator outputs",
                 plan.requests().len(), plan.fused_window_count(), plan.fused_indicator_count());
        let started = Instant::now();
        let packed = pack_dense_batches(&symbols);
        let packing = started.elapsed().as_secs_f64();
        validate_full_plan(start, &packed)?;
        println!("Verified all 14 indicator outputs for every timestamp and instrument, including rolling-equivalent weighted sum");
        let compare_only = args[3] == "fused_compare";
        let modes: &[&'static str] = if compare_only { &["manual_fused_packed", "full_plan_packed"] }
            else { &["manual_fused_packed", "full_plan_packed", "rolling_plan_packed", "full_plan_symbol_major", "full_plan_compact"] };
        let mut measurements = vec![Measurement { mode: "load", seconds: load_seconds }, Measurement { mode: "packing", seconds: packing }];
        for round in 0..if compare_only { 5 } else { 3 } {
            for position in 0..modes.len() {
                let mode = modes[(round + position) % modes.len()];
                let seconds = match mode {
                    "manual_fused_packed" => replay_fused::<false>(start, &packed),
                    "full_plan_packed" => replay_full_plan(start, &packed, false),
                    "rolling_plan_packed" => replay_full_plan(start, &packed, true),
                    "full_plan_symbol_major" => replay_full_plan_columns(start, &symbols),
                    "full_plan_compact" => replay_full_plan_compact(start, &packed),
                    _ => unreachable!(),
                };
                println!("Round {} | {mode} | {seconds:.3}s", round + 1);
                measurements.push(Measurement { mode, seconds });
            }
        }
        fs::write(path, serde_json::to_string_pretty(&measurements)?)?;
        return Ok(());
    }
    if args.get(3).is_some_and(|mode| mode == "dispatch") {
        validate_dispatch(start, &symbols)?;
        println!("Verified grouped and compact outputs against independent functions for all {ROWS} timestamps");
        let modes = ["manual", "grouped", "compact"];
        let mut measurements = Vec::new();
        for round in 0..5 {
            for position in 0..modes.len() {
                let mode = modes[(round + position) % modes.len()];
                let seconds = match mode {
                    "manual" => replay_selected_indicators::<false>(start, &symbols),
                    "grouped" => replay_selected_indicators::<true>(start, &symbols),
                    "compact" => replay_compact_indicators(start, &symbols),
                    _ => unreachable!(),
                };
                println!("Round {} | {mode} | {seconds:.3}s", round + 1);
                measurements.push(Measurement { mode, seconds });
            }
        }
        fs::write(path, serde_json::to_string_pretty(&measurements)?)?;
        return Ok(());
    }
    if let Some(mode @ ("plan_profile" | "manual_profile")) = args.get(3).map(String::as_str) {
        let mut measurements = Vec::new();
        for _ in 0..12 {
            let seconds = if mode == "plan_profile" { replay_selected_indicators::<true>(start, &symbols) }
                          else { replay_selected_indicators::<false>(start, &symbols) };
            println!("{mode}: {seconds:.3}s");
            measurements.push(Measurement { mode: if mode == "plan_profile" { "planned_close_indicators" }
                                               else { "manual_close_indicators" }, seconds });
        }
        fs::write(path, serde_json::to_string_pretty(&measurements)?)?;
        return Ok(());
    }
    if args.get(3).is_some_and(|mode| mode == "selection") {
        let modes = ["full_history", "close_history", "manual_close_indicators", "planned_close_indicators"];
        let mut measurements = vec![Measurement { mode: "full_parquet_load", seconds: load_seconds }];
        for _ in 0..3 {
            let seconds = projected_close_load(Path::new(&args[1]), &symbols)?;
            println!("Plan-based close-only Parquet projection: {seconds:.3}s");
            measurements.push(Measurement { mode: "projected_parquet_load", seconds });
        }
        for round in 0..3 {
            for position in 0..modes.len() {
                let mode = modes[(round + position) % modes.len()];
                let seconds = match mode {
                    "full_history" => replay_selected_history::<false>(start, &symbols),
                    "close_history" => replay_selected_history::<true>(start, &symbols),
                    "manual_close_indicators" => replay_selected_indicators::<false>(start, &symbols),
                    "planned_close_indicators" => replay_selected_indicators::<true>(start, &symbols),
                    _ => unreachable!(),
                };
                println!("Round {} | {mode} | {seconds:.3}s", round + 1);
                measurements.push(Measurement { mode, seconds });
            }
        }
        fs::write(path, serde_json::to_string_pretty(&measurements)?)?;
        return Ok(());
    }
    if args.get(3).is_some_and(|mode| mode == "optimize") {
        let started = Instant::now();
        let packed = pack_dense_batches(&symbols);
        let pack_seconds = started.elapsed().as_secs_f64();
        let max_error = validate_fused(start, &packed)?;
        println!("Verified every fused and SIMD output, maximum relative rolling difference {max_error:e}");
        let mut measurements = vec![Measurement { mode: "packing", seconds: pack_seconds }];
        let modes = ["packed_batches", "fused_scalar", "fused_avx2"];
        for round in 0..3 {
            for position in 0..modes.len() {
                let mode = modes[(round + position) % modes.len()];
                let seconds = match mode {
                    "packed_batches" => replay_packed(start, &packed),
                    "fused_scalar" => replay_fused::<false>(start, &packed),
                    "fused_avx2" => replay_fused::<true>(start, &packed),
                    _ => unreachable!(),
                };
                println!("Round {} | {mode} | {:.3}s", round + 1, seconds);
                measurements.push(Measurement { mode, seconds });
            }
        }
        let report = Report { instruments: SYMBOLS, timestamps: ROWS, candles: SYMBOLS * ROWS,
                              load_seconds, history_capacity: HISTORY_CAPACITY,
                              history_value_bytes: SYMBOLS * HISTORY_CAPACITY * 2 * 6 * 8,
                              maximum_relative_error: max_error, measurements };
        fs::write(path, serde_json::to_string_pretty(&report)?)?;
        return Ok(());
    }
    if args.get(3).is_some_and(|mode| mode == "layout") {
        let started = Instant::now();
        let packed = pack_dense_batches(&symbols);
        let pack_seconds = started.elapsed().as_secs_f64();
        println!("Packed synchronized market batches: {:.3}s", pack_seconds);
        let mut measurements = vec![Measurement { mode: "packing", seconds: pack_seconds }];
        for _ in 0..3 {
            let original = replay::<true, false, true>(start, &symbols);
            let packed_time = replay_packed(start, &packed);
            println!("Symbol-major {:.3}s, contiguous batches {:.3}s", original, packed_time);
            measurements.push(Measurement { mode: "symbol_major", seconds: original });
            measurements.push(Measurement { mode: "packed_batches", seconds: packed_time });
        }
        fs::write(path, serde_json::to_string_pretty(&measurements)?)?;
        return Ok(());
    }
    if args.len() == 4 {
        let mut measurements = Vec::new();
        for _ in 0..4 {
            let seconds = replay::<true, false, true>(start, &symbols);
            println!("Profile replay: {:.3}s", seconds);
            measurements.push(Measurement { mode: "rolling_functions", seconds });
        }
        fs::write(path, serde_json::to_string_pretty(&measurements)?)?;
        return Ok(());
    }
    let maximum_relative_error = validate_rolling(start, &symbols)?;
    println!("Verified every rolling output against window recomputation: maximum relative difference {maximum_relative_error:e}");

    let mut measurements = Vec::new();
    for round in 0..3 {
        for position in 0..MODES.len() {
            let mode = MODES[(round + position) % MODES.len()];
            let seconds = match mode {
                "ring_only" => replay::<false, false, false>(start, &symbols),
                "incremental" => replay::<true, false, false>(start, &symbols),
                "all_functions" => replay::<true, true, false>(start, &symbols),
                "rolling_functions" => replay::<true, false, true>(start, &symbols),
                _ => unreachable!(),
            };
            println!("Round {} | {} | {:.3}s", round + 1, mode, seconds);
            measurements.push(Measurement { mode, seconds });
        }
    }
    let report = Report { instruments: SYMBOLS, timestamps: ROWS, candles: SYMBOLS * ROWS,
                          load_seconds, history_capacity: HISTORY_CAPACITY,
                          history_value_bytes: SYMBOLS * HISTORY_CAPACITY * 2 * 6 * 8,
                          maximum_relative_error, measurements };
    fs::write(path, serde_json::to_string_pretty(&report)?)?;
    println!("Report: {}", path.display());
    Ok(())
}
