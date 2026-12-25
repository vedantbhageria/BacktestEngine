//! Unix-domain-socket adapter for the Rust backtest engine.
//! Historical replay uses the same producer, snapshots, strategy and
//! execution/portfolio path as the other sandbox workloads.

use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Float64Array, Int8Array, Int64Array, RecordBatch};
use arrow_ipc::writer::FileWriter;
use arrow_schema::{DataType, Field, Schema};
use backtest_engine::event_engine::{IndicatorProducer, SnapshotView, Strategy};
use backtest_engine::execution::{CandleModel, ExecutionConfig, ExecutionUnits, LiquidityModel, MarketTimeInForce, SlippageModel};
use backtest_engine::history::Bar;
use backtest_engine::indicator_plan::{IndicatorPlan, IndicatorRequest, IndicatorSpec, IndicatorUsage, IndicatorValue};
use backtest_engine::margin::{MarginModel, Money};
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
use backtest_engine::order::{OrderActions, OrderId, OrderKind, OrderRequest, OrderUpdate, ReportKind, Side};
use backtest_engine::portfolio::{CollateralAccount, CollateralMode, InstrumentRisk, PortfolioConfig};
use backtest_engine::sandbox::{ExecutionConditions, SandboxSettings};
use serde::Serialize;
use prost::Message;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, Condvar, atomic::{AtomicU64, AtomicUsize, Ordering}};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod candles;
mod control;
mod ipc;
mod results;
use control::{Operation, Reply, Request};
use ipc::UnixStream;
use results::{Charge, ResultStore};

const INTERVAL_NS: i64 = 60_000_000_000;
const PRICE_SCALE: f64 = 100_000_000.0;
const PRICE_TICK: f64 = 0.00000001;
const QUANTITY_LOT: f64 = 0.001;
const MONEY_SCALE: Money = 100_000_000_000;
const STARTING_CASH: Money = 100_000 * MONEY_SCALE;

#[derive(Serialize)]
struct ChartFill { time: i64, side: &'static str, price: f64, quantity: f64, order_id: u64 }

#[derive(Serialize)]
struct Summary {
    initial_equity: f64,
    final_equity: f64,
    cash: f64,
    open_positions: usize,
    realized_pnl: f64,
    fees: f64,
    signals: usize,
    orders: usize,
    rejected_orders: usize,
    fills: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RunKey { symbol: String, fast: usize, slow: usize, quantity_lots: u64 }

struct ChartRun {
    candles: Vec<candles::Source>,
    series: Vec<InstrumentSeries>,
    equity: Vec<f64>,
    positions: Vec<f64>,
    summary: Summary,
    total_bars: usize,
    // Dropped last so the budget is credited after the buffers are freed.
    charge: Option<Charge<StoredRun>>,
}

#[derive(Serialize)]
struct RunResponse<'a> {
    run_id: Option<&'a str>,
    summary_only: bool,
    positions: &'a [f64],
    symbols: &'a [String],
    fast: usize,
    slow: usize,
    quantity: f64,
    interval_ms: i64,
    first_open_ms: i64,
    last_open_ms: i64,
    total_bars: usize,
    instrument_count: usize,
    slippage_percent: f64,
    compute_ms: f64,
    summary: &'a Summary,
}

struct InstrumentSeries {
    fast: Vec<f64>,
    slow: Vec<f64>,
    signals: Vec<i8>,
    fills: Vec<ChartFill>,
}

impl InstrumentSeries {
    fn new(rows: usize) -> Self {
        Self { fast: Vec::with_capacity(rows), slow: Vec::with_capacity(rows),
            signals: Vec::with_capacity(rows), fills: Vec::new() }
    }
}

/// Bytes to reserve before a capture, and the part left for growing fill lists.
fn capture_bytes(candles: &[candles::Source], symbols: &[String]) -> (usize, usize) {
    let rows = candles[0].rows;
    let bars = rows * candles.len();
    // One byte per bar covers about one fill every 48 bars. Busier strategies
    // extend their reservation while running.
    let spare = bars;
    let fixed = candles.iter().map(|source| size_of::<candles::Source>() + source.allocated_bytes()).sum::<usize>()
        + symbols.iter().map(|symbol| size_of::<String>() + symbol.capacity()).sum::<usize>()
        + candles.len() * (size_of::<InstrumentSeries>() + size_of::<f64>());
    (fixed + bars * (2 * size_of::<f64>() + size_of::<i8>()) + rows * size_of::<f64>() + spare, spare)
}

struct EmaCrossover {
    capture: bool,
    series: Vec<InstrumentSeries>,
    equity: Vec<f64>,
    signals: usize,
    fill_count: usize,
    slow: usize,
    quantity_lots: u64,
    working: Vec<Option<OrderId>>,
    bars_seen: usize,
    capture_error: Option<anyhow::Error>,
    charge: Option<Charge<StoredRun>>,
}

impl EmaCrossover {
    fn capture_fill(&mut self, slot: usize, fill: ChartFill) -> Result<()> {
        let fills = &mut self.series[slot].fills;
        if fills.len() == fills.capacity() {
            // Both lists exist while the old one is copied, so charge the new one first.
            let charge = self.charge.as_mut().context("Uncharged chart capture")?;
            let old = fills.capacity();
            let new = (old * 2).max(4);
            charge.take(new * size_of::<ChartFill>())?;
            fills.reserve_exact(new - old);
            charge.give_back(old * size_of::<ChartFill>());
        }
        fills.push(fill);
        Ok(())
    }
}

impl Strategy for EmaCrossover {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
        self.bars_seen += 1;
        let ready = self.bars_seen >= self.slow;
        if self.capture {
            self.equity.push(orders.portfolio().unwrap().account(0).unwrap().equity().unwrap() as f64 / MONEY_SCALE as f64);
        }
        for event in view.iter() {
            let mut signal = 0;
            if ready && event.indicators[2] == IndicatorValue::Signal(true) { signal = 1; }
            if ready && event.indicators[3] == IndicatorValue::Signal(true) { signal = -1; }
            if self.capture {
                let series = &mut self.series[event.instrument.slot as usize];
                series.fast.push(event.indicators[0].as_scalar().unwrap_or(f64::NAN));
                series.slow.push(event.indicators[1].as_scalar().unwrap_or(f64::NAN));
                series.signals.push(signal);
            }
            if signal == 0 { continue; }
            self.signals += 1;
            let working = &mut self.working[event.instrument.slot as usize];
            if working.is_some_and(|id| orders.order(id).is_some_and(|order| !order.status.is_terminal())) {
                continue;
            }
            let portfolio = orders.portfolio().expect("Chart strategy portfolio");
            let position = portfolio.position(event.instrument).expect("Known chart instrument").quantity_lots;
            let action = if signal == 1 && position == 0 {
                Some((Side::Buy, self.quantity_lots))
            } else if signal == -1 && position > 0 {
                Some((Side::Sell, u64::try_from(position).expect("Spot position quantity")))
            } else { None };
            if let Some((side, quantity_lots)) = action {
                *working = Some(orders.submit(OrderRequest {
                    instrument: event.instrument, side, quantity_lots, kind: OrderKind::Market,
                }).expect("Valid EMA order"));
            }
        }
    }

    fn on_order_update(&mut self, update: &OrderUpdate, _orders: &mut OrderActions<'_>) {
        if let ReportKind::Fill(fill) = update.report.kind {
            self.fill_count += 1;
            if !self.capture || self.capture_error.is_some() { return; }
            let result = self.capture_fill(update.order.request.instrument.slot as usize, ChartFill {
                time: update.report.timestamp_ns / 1_000_000,
                side: if update.order.request.side == Side::Buy { "buy" } else { "sell" },
                price: fill.price_ticks as f64 * PRICE_TICK,
                quantity: fill.quantity_lots as f64 * QUANTITY_LOT,
                order_id: update.order.id.value(),
            });
            // Callbacks cannot fail. The replay loop stops on this error.
            self.capture_error = result.err();
        }
    }
}

#[derive(Clone, Copy)]
enum OrderStorage<'a> {
    Full,
    Compact(&'a Path),
    Background(&'a Path),
    Slots(&'a Path),
}

fn replay(candles: Vec<candles::Source>, symbols: &[String], key: &RunKey, capture: Option<Charge<StoredRun>>, storage: OrderStorage<'_>) -> Result<ChartRun> {
    let summary_only = capture.is_none();
    let rows = candles[0].rows;
    let first = candles[0].first_ms;
    ensure!(candles.iter().all(|stream| stream.rows == rows && stream.first_ms == first), "Minute instruments must share the same time grid");
    let count = candles.len();
    let total_bars = rows * count;
    let instruments: Vec<_> = (0..count).map(|slot| InstrumentId::new(0, slot as u32)).collect();
    let registry = MarketRegistry::new(vec![MarketDefinition::new("Synthetic Binance", symbols.to_vec())?])?;
    let plan = IndicatorPlan::new(vec![
        IndicatorRequest { spec: IndicatorSpec::Ema(NonZeroUsize::new(key.fast).unwrap()), usage: IndicatorUsage::Strategy },
        IndicatorRequest { spec: IndicatorSpec::Ema(NonZeroUsize::new(key.slow).unwrap()), usage: IndicatorUsage::Strategy },
        IndicatorRequest { spec: IndicatorSpec::CrossAbove { left: 0, right: 1 }, usage: IndicatorUsage::Strategy },
        IndicatorRequest { spec: IndicatorSpec::CrossAbove { left: 1, right: 0 }, usage: IndicatorUsage::Strategy },
    ])?;
    let portfolio = PortfolioConfig {
        accounts: vec![CollateralAccount { name: "Chart sandbox".into(), currency: "USDT".into(), money_scale: MONEY_SCALE, initial_cash: STARTING_CASH, mode: CollateralMode::Cross }],
        models: vec![MarginModel::CashSpot], groups: vec![],
        instruments: instruments.iter().map(|&instrument| InstrumentRisk { instrument, account: 0, model: 0, price_tick: PRICE_TICK,
            tick_lot_value: 1, fee_bps: 10, market_order_buffer_bps: 600 }).collect(),
    };
    let settings = SandboxSettings {
        execution_conditions: ExecutionConditions {
            simulator: ExecutionConfig {
                candle: CandleModel::PreviousVolumeAtOpen, latency_ns: 0,
                liquidity: LiquidityModel::VolumeParticipation { percent: 10.0, missing_trade_lots: None },
                market_time_in_force: MarketTimeInForce::ImmediateOrCancel,
                units: ExecutionUnits { price_tick: PRICE_TICK, quantity_lot: QUANTITY_LOT },
                ..ExecutionConfig::default()
            }, ..ExecutionConditions::default()
        },
        portfolio_and_margin: Some(portfolio), ..SandboxSettings::default()
    };
    let strategy = EmaCrossover {
        capture: !summary_only,
        series: if summary_only { Vec::new() } else { (0..count).map(|_| InstrumentSeries::new(rows)).collect() },
        equity: if summary_only { Vec::new() } else { Vec::with_capacity(rows) }, signals: 0, fill_count: 0,
        slow: key.slow, quantity_lots: key.quantity_lots, working: vec![None; count],
        bars_seen: 0, capture_error: None, charge: capture,
    };
    let mut producer = IndicatorProducer::new(&plan, &registry);
    let (mut engine, mut simulator) = settings.create_engine(&registry, plan.requests().len(), strategy)?;
    match storage {
        OrderStorage::Full => {}
        OrderStorage::Compact(path) => engine.enable_compact_orders(path)?,
        OrderStorage::Background(path) => engine.enable_async_compact_orders(path)?,
        OrderStorage::Slots(path) => engine.enable_slot_orders(path)?,
    }
    let (mut tx, mut rx) = settings.event_channel(count, plan.requests().len()).map_err(|_| anyhow::anyhow!("Invalid chart event queue"))?;
    let sources = &candles;
    std::thread::scope(|scope| -> Result<()> {
        // A rendezvous lets decoding overlap indicator computation. At most
        // two synchronized chunks are live, even if the simulator falls behind.
        let (send, ready) = std::sync::mpsc::sync_channel(0);
        let loader = scope.spawn(move || -> Result<()> {
            let mut streams = sources.iter().map(|source| source.stream(0, rows)).collect::<Result<Vec<_>>>()?;
            for _ in (0..rows).step_by(candles::CHUNK) {
                let mut batches = vec![Vec::new(); streams.len()];
                for (stream, batch) in streams.iter_mut().zip(&mut batches) {
                    stream.next_chunk(batch)?;
                }
                if send.send(batches).is_err() { break; }
            }
            Ok(())
        });
        let handle = scope.spawn(move || -> Result<()> {
            for batches in ready {
                let chunk_rows = batches[0].len();
                let mut index = 0;
                while index < chunk_rows * 2 {
                    tx.publish(|block| {
                        for _ in 0..block.capacity() {
                            if index == chunk_rows * 2 { break; }
                            let row = index / 2;
                            let closing = batches[0][row].timestamp_ns;
                            let opening = closing - INTERVAL_NS;
                            if index % 2 == 0 {
                                let input = instruments.iter().copied().zip(batches.iter().map(|stream| stream[row].open));
                                block.append(|slot| producer.fill_opens(slot, opening, input))?;
                            } else {
                                let input = instruments.iter().copied().zip(batches.iter().map(|stream| stream[row]));
                                block.append(|slot| producer.fill_candles(slot, opening, closing, input))?;
                            }
                            index += 1;
                        }
                        Ok(())
                    }).map_err(|error| anyhow::anyhow!("Chart producer failed: {error:?}"))?;
                }
            }
            Ok(())
        });
        let consumed = (|| -> Result<()> {
            while let Some(result) = rx.receive_mut(|block| engine.process_block_with_simulator(block, &mut simulator)) {
                result?;
                if let Some(error) = &engine.strategy().capture_error { anyhow::bail!("{error}"); }
            }
            Ok(())
        })();
        drop(rx);
        let produced = handle.join().map_err(|_| anyhow::anyhow!("Chart producer panicked"))?;
        let loaded = loader.join().map_err(|_| anyhow::anyhow!("Candle reader panicked"))?;
        consumed?;
        produced?;
        loaded
    })?;
    engine.flush_order_archive()?;
    let (orders, rejected_orders) = engine.order_counts();
    let strategy = engine.strategy();
    let portfolio = engine.portfolio().unwrap();
    let balance = portfolio.account(0).unwrap();
    let summary = Summary {
        initial_equity: STARTING_CASH as f64 / MONEY_SCALE as f64,
        final_equity: balance.equity()? as f64 / MONEY_SCALE as f64, cash: balance.cash as f64 / MONEY_SCALE as f64,
        open_positions: portfolio.quantity_lots(0).unwrap().iter().filter(|&&quantity| quantity != 0).count(),
        realized_pnl: balance.realized_pnl as f64 / MONEY_SCALE as f64, fees: balance.fees as f64 / MONEY_SCALE as f64,
        signals: strategy.signals, orders, rejected_orders,
        fills: strategy.fill_count,
    };
    let captured = if summary_only { 0 } else { rows };
    let captured_series = if summary_only { 0 } else { count };
    ensure!(strategy.bars_seen == rows && strategy.equity.len() == captured
        && strategy.series.len() == captured_series
        && strategy.series.iter().all(|item| item.fast.len() == rows && item.slow.len() == rows && item.signals.len() == rows)
        && engine.stats().opening_events as usize == total_bars && engine.stats().events as usize == total_bars * 2, "Incomplete replay");
    let positions = portfolio.quantity_lots(0).unwrap().iter().map(|&lots| lots as f64 * QUANTITY_LOT).collect();
    let strategy = engine.into_strategy();
    Ok(ChartRun { candles, series: strategy.series, equity: strategy.equity, positions, summary, total_bars, charge: strategy.charge })
}

struct App {
    files: BTreeMap<String, PathBuf>,
    run_slots: (Mutex<usize>, Condvar),
    run_limit: usize,
    replay_index: Option<ReplayIndex>,
    results: Arc<ResultStore<StoredRun>>,
    transfer_dir: PathBuf,
    sequence: AtomicU64,
}

struct StoredRun {
    symbols: Vec<String>,
    result: ChartRun,
}

impl StoredRun {
    fn allocated_bytes(&self) -> usize {
        let run = &self.result;
        run.candles.capacity() * size_of::<candles::Source>()
            + run.candles.iter().map(candles::Source::allocated_bytes).sum::<usize>()
            + self.symbols.capacity() * size_of::<String>() + self.symbols.iter().map(String::capacity).sum::<usize>()
            + run.series.capacity() * size_of::<InstrumentSeries>()
            + run.series.iter().map(|item| (item.fast.capacity() + item.slow.capacity()) * size_of::<f64>()
                + item.signals.capacity() + item.fills.capacity() * size_of::<ChartFill>()).sum::<usize>()
            + (run.equity.capacity() + run.positions.capacity()) * size_of::<f64>()
    }
}

struct ReplayIndex {
    executable: PathBuf,
    directory: PathBuf,
}

impl ReplayIndex {
    fn clear(&self) -> Result<Vec<u8>> {
        let output = Command::new(&self.executable)
            .arg("cache-clear-json").arg(&self.directory).arg("20000000").output()?;
        ensure!(output.status.success(), "Replay index clear failed: {}", String::from_utf8_lossy(&output.stderr));
        let result: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        Ok(serde_json::to_vec(&result)?)
    }
}

struct RunPermit<'a>(&'a App);
impl Drop for RunPermit<'_> {
    fn drop(&mut self) {
        let (slots, available) = &self.0.run_slots;
        *slots.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
        available.notify_one();
    }
}

fn backtest(app: &App, request: &Request) -> Result<Vec<u8>> {
    let started = Instant::now();
    let (slots, available) = &app.run_slots;
    let mut active = slots.lock().unwrap_or_else(|e| e.into_inner());
    while *active >= app.run_limit {
        active = available.wait(active).unwrap_or_else(|e| e.into_inner());
    }
    *active += 1;
    drop(active);
    let _permit = RunPermit(app);
    let symbol = request.universe.clone();
    let fast = request.fast as usize;
    let slow = request.slow as usize;
    let quantity_lots = request.quantity_lots;
    ensure!(fast > 0 && fast < slow && slow <= 10_000, "EMA periods must satisfy 1 ≤ fast < slow ≤ 10,000");
    ensure!((1..=1_000_000).contains(&quantity_lots), "Invalid order quantity");
    let key = RunKey { symbol, fast, slow, quantity_lots };
    let symbols: Vec<String> = if key.symbol == "ALL" { app.files.keys().cloned().collect() } else { vec![key.symbol.clone()] };
    let window = candles::bounds(&request.start_date, &request.end_date)?;
    let candles = symbols.iter().map(|symbol| {
        let path = app.files.get(symbol).context("Unknown instrument")?;
        candles::Source::open(path, window).map_err(|error| anyhow::anyhow!("{symbol}: {error}"))
    }).collect::<Result<Vec<_>>>()?;
    // Reserve before the replay allocates its chart buffers.
    let capture = if request.summary_only { None } else {
        let (bytes, spare) = capture_bytes(&candles, &symbols);
        Some(app.results.reserve(bytes)?.with_spare(spare))
    };
    let archive;
    let storage = match std::env::var("BTE_COMPACT_ORDERS").as_deref() {
        Ok(mode @ ("1" | "async" | "slots")) => {
            archive = app.transfer_dir.join(format!("orders-{}-{}.bin", std::process::id(),
                app.sequence.fetch_add(1, Ordering::Relaxed)));
            match mode {
                "slots" => OrderStorage::Slots(&archive),
                "async" => OrderStorage::Background(&archive),
                _ => OrderStorage::Compact(&archive),
            }
        }
        _ => OrderStorage::Full,
    };
    let run = replay(candles, &symbols, &key, capture, storage)?;
    let slippage_percent = match ExecutionConfig::default().slippage {
        SlippageModel::FixedPercent(percent) => percent, SlippageModel::None => 0.0,
    };
    let compute_ms = started.elapsed().as_secs_f64() * 1000.0;
    let run_id = format!("{}-{}", SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
        app.sequence.fetch_add(1, Ordering::Relaxed));
    let response = serde_json::to_vec(&RunResponse {
        run_id: (!request.summary_only).then_some(run_id.as_str()), summary_only: request.summary_only,
        positions: &run.positions, symbols: &symbols, fast, slow, quantity: quantity_lots as f64 * QUANTITY_LOT,
        first_open_ms: run.candles[0].first_ms, last_open_ms: run.candles[0].time_ms(run.candles[0].rows - 1),
        interval_ms: 60_000, total_bars: run.total_bars, instrument_count: symbols.len(), slippage_percent,
        compute_ms, summary: &run.summary,
    })?;
    if request.summary_only { return Ok(response); }
    let mut stored = StoredRun { symbols, result: run };
    let bytes = stored.allocated_bytes();
    stored.result.charge.as_mut().context("Uncharged chart capture")?.settle(bytes)?;
    app.results.insert(run_id, stored, bytes);
    let usage = app.results.usage();
    // A closed log must not lose a finished run.
    let _ = writeln!(std::io::stderr(), "Chart results: {} runs, {:.1} of {} MiB reserved, {} evicted", usage.runs,
        usage.used as f64 / results::MIB as f64, app.results.limit() / results::MIB, usage.evicted);
    Ok(response)
}

type TransferReply = (Reply, Option<ipc::ArrowMapping>);

fn chart_data(app: &App, request: &Request) -> Result<TransferReply> {
    let stored = app.results.get(&request.run_id)
        .context("Backtest result expired or unknown; run the strategy again")?;
    let slot = stored.symbols.iter().position(|symbol| symbol == &request.symbol)
        .context("Instrument is outside this backtest universe")?;
    let run = &stored.result;
    let source = &run.candles[slot];
    let series = &run.series[slot];
    let (start, end) = if request.rows > 0 {
        let start = usize::try_from(request.offset)?;
        ensure!(start < source.rows, "Chart offset outside result");
        (start, start.saturating_add(request.rows as usize).min(source.rows))
    } else {
        ensure!((1..=91).contains(&request.days), "Invalid chart range");
        (source.rows.saturating_sub(request.days as usize * 1440), source.rows)
    };
    let bars = source.page(start, end)?;
    let first_time = (bars[0].timestamp_ns - INTERVAL_NS) / 1_000_000;
    let last_time = (bars[bars.len() - 1].timestamp_ns - INTERVAL_NS) / 1_000_000;
    let fills = &series.fills[series.fills.partition_point(|fill| fill.time < first_time)
        ..series.fills.partition_point(|fill| fill.time <= last_time)];
    let mut metadata = serde_json::json!({
        "symbol": request.symbol, "position": run.positions[slot], "fills": fills,
        "run_id": request.run_id, "offset": start, "total_rows": source.rows
    });
    // Viewport requests may ask for the range overview alongside the first
    // page. Later pages set days=0 and carry only their own candle/fill data.
    if request.rows > 0 && request.days > 0 {
        ensure!(request.days <= 91, "Invalid chart range");
        let range_start = source.rows.saturating_sub(request.days as usize * 1440);
        let first = source.time_ms(range_start);
        let last = source.time_ms(source.rows - 1);
        let range_fills = &series.fills[series.fills.partition_point(|fill| fill.time < first)
            ..series.fills.partition_point(|fill| fill.time <= last)];
        let equity = &run.equity[range_start..source.rows];
        let bucket = equity.len().div_ceil(256);
        let mut points = vec![(0, equity[0])];
        // Preserve both extrema of each bucket in chronological order so a
        // compact overview retains peaks and drawdowns.
        for (index, chunk) in equity.chunks(bucket).enumerate() {
            let min = chunk.iter().enumerate().min_by(|a, b| a.1.total_cmp(b.1)).unwrap();
            let max = chunk.iter().enumerate().max_by(|a, b| a.1.total_cmp(b.1)).unwrap();
            let mut extrema = [(index * bucket + min.0, *min.1), (index * bucket + max.0, *max.1)];
            extrema.sort_unstable_by_key(|point| point.0);
            points.extend(extrema);
        }
        points.push((equity.len() - 1, equity[equity.len() - 1]));
        metadata["overview"] = serde_json::json!({
            "range_start": range_start, "rows": equity.len(), "first_time": first,
            "last_time": last, "equity": points, "fill_count": range_fills.len(),
            "recent_fills": &range_fills[range_fills.len().saturating_sub(12)..]
        });
    }
    let chart_metadata = serde_json::to_string(&metadata)?;
    let fields = vec![
        Field::new("time", DataType::Int64, false),
        Field::new("open", DataType::Float64, false), Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false), Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("ema_fast", DataType::Float64, true), Field::new("ema_slow", DataType::Float64, true),
        Field::new("signal", DataType::Int8, false), Field::new("equity", DataType::Float64, false),
    ];
    let schema = Arc::new(Schema::new_with_metadata(fields, HashMap::from([("chart".into(), chart_metadata)])));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(bars.iter().map(|bar| (bar.timestamp_ns - INTERVAL_NS) / 1_000_000))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.open))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.high))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.low))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.close))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.volume))),
        Arc::new(Float64Array::from_iter(series.fast[start..end].iter().map(|&value| value.is_finite().then_some(value)))),
        Arc::new(Float64Array::from_iter(series.slow[start..end].iter().map(|&value| value.is_finite().then_some(value)))),
        Arc::new(Int8Array::from(series.signals[start..end].to_vec())),
        Arc::new(Float64Array::from(run.equity[start..end].to_vec())),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    #[cfg(windows)]
    {
        let name = format!("Local\\BacktestEngine-{}-{}-{}", std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
            app.sequence.fetch_add(1, Ordering::Relaxed));
        // Fixed-width columns require fewer than 80 bytes per row including
        // validity bits. Reserve additional space for IPC headers, alignment,
        // and the schema metadata repeated in the footer.
        let capacity = bars.len() * 80 + schema.metadata()["chart"].len() * 2 + 65_536;
        let mut mapping = ipc::ArrowMapping::new(&name, capacity)?;
        let bytes = {
            let mut cursor = std::io::Cursor::new(mapping.buffer());
            {
                let mut writer = FileWriter::try_new(&mut cursor, &schema)?;
                writer.write(&batch)?;
                writer.finish()?;
            }
            cursor.position()
        };
        Ok((Reply {version:1, arrow_bytes:bytes, arrow_mapping:name, ..Reply::default()}, Some(mapping)))
    }
    #[cfg(unix)]
    {
        let path = app.transfer_dir.join(format!("chart-{}-{}.arrow", std::process::id(),
            app.sequence.fetch_add(1, Ordering::Relaxed)));
        let file = ipc::create_transfer(&path)?;
        let written = (|| -> Result<()> {
            let mut writer = FileWriter::try_new(file, &schema)?;
            writer.write(&batch)?;
            writer.finish()?;
            Ok(())
        })();
        if let Err(error) = written {
            let _ = fs::remove_file(&path);
            return Err(error);
        }
        Ok((Reply { version: 1, arrow_bytes: fs::metadata(&path)?.len(),
            arrow_path: path.to_string_lossy().into_owned(), ..Reply::default() }, None))
    }
}

fn dispatch(app: &App, request: Request) -> Result<TransferReply> {
    ensure!(request.version == 1, "Unsupported command protocol version");
    let metadata_json = match Operation::try_from(request.operation)? {
        Operation::ListSymbols => serde_json::to_vec(&app.files.keys().collect::<Vec<_>>())?,
        Operation::RunBacktest => backtest(app, &request)?,
        Operation::GetChartData => return chart_data(app, &request),
        Operation::ClearReplayIndex => app.replay_index.as_ref().context("Replay index is not configured")?.clear()?,
        Operation::ReleaseArrow => anyhow::bail!("No Arrow mapping is awaiting release"),
        Operation::Unspecified => anyhow::bail!("Missing operation"),
    };
    Ok((Reply { version: 1, metadata_json, ..Reply::default() }, None))
}

struct Connection {
    writer: Mutex<UnixStream>,
    pending: Mutex<Option<HashMap<String, ipc::ArrowMapping>>>,
    in_flight: AtomicUsize,
}

impl Connection {
    fn respond(&self, id: u64, result: Result<TransferReply>) -> Result<()> {
        let (mut response, mapping) = result.unwrap_or_else(|error|
            (Reply { version: 1, error: error.to_string(), ..Reply::default() }, None));
        response.request_id = id;
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sections) = pending.as_mut() {
            if let Some(mapping) = mapping { sections.insert(response.arrow_mapping.clone(), mapping); }
            let bytes = response.encode_to_vec();
            let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            let result = writer.write_all(&(bytes.len() as u32).to_le_bytes())
                .and_then(|_| writer.write_all(&bytes));
            if result.is_ok() { return Ok(()); }
            pending.take();
            if !response.arrow_path.is_empty() { let _ = fs::remove_file(&response.arrow_path); }
            return Err(result.unwrap_err().into());
        }
        if !response.arrow_path.is_empty() { let _ = fs::remove_file(&response.arrow_path); }
        Ok(())
    }
}

fn handle(mut stream: UnixStream, app: Arc<App>) -> Result<()> {
    let session = Arc::new(Connection {
        writer: Mutex::new(stream.try_clone()?),
        pending: Mutex::new(Some(HashMap::new())),
        in_flight: AtomicUsize::new(0),
    });
    let result = (|| -> Result<()> {
        loop {
            let mut header = [0u8; 4];
            match stream.read_exact(&mut header) {
                Ok(()) => (),
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => return Err(error.into()),
            }
            let length = u32::from_le_bytes(header) as usize;
            ensure!((1..=1_048_576).contains(&length), "Invalid command frame length");
            let mut payload = vec![0; length];
            stream.read_exact(&mut payload)?;
            let request = Request::decode(payload.as_slice())?;
            let id = request.request_id;
            if request.version != 1 {
                session.respond(id, Err(anyhow::anyhow!("Unsupported command protocol version")))?;
                continue;
            }
            if request.operation == Operation::ReleaseArrow as i32 {
                let removed = session.pending.lock().unwrap_or_else(|e| e.into_inner())
                    .as_mut().and_then(|sections| sections.remove(&request.arrow_mapping));
                session.respond(id, if removed.is_some() { Ok((Reply { version: 1, ..Reply::default() }, None)) }
                    else { Err(anyhow::anyhow!("Unknown Arrow mapping")) })?;
                continue;
            }
            // Request ID zero preserves the serialized protocol and its latency baseline.
            if id == 0 {
                session.respond(id, dispatch(&app, request))?;
                continue;
            }
            if session.in_flight.fetch_add(1, Ordering::Relaxed) >= 64 {
                session.in_flight.fetch_sub(1, Ordering::Relaxed);
                session.respond(id, Err(anyhow::anyhow!("Too many outstanding requests")))?;
                continue;
            }
            let app = app.clone();
            let session = session.clone();
            std::thread::spawn(move || {
                let result = dispatch(&app, request);
                let _ = session.respond(id, result);
                session.in_flight.fetch_sub(1, Ordering::Relaxed);
            });
        }
    })();
    session.pending.lock().unwrap_or_else(|e| e.into_inner()).take();
    result
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(args.len() == 4 || args.len() == 6,
        "Usage: backtest_chart_server DATASET_DIRECTORY UNIX_SOCKET TRANSFER_DIRECTORY [SCHEDULER_BINARY SCHEDULE_DIRECTORY]");
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(&args[1])? {
        let path = entry?.path();
        if path.extension().and_then(|value| value.to_str()) == Some("parquet") {
            files.insert(path.file_stem().context("Missing instrument symbol")?.to_string_lossy().into_owned(), path);
        }
    }
    ensure!(!files.is_empty(), "No Parquet instruments found");
    let replay_index = if args.len() == 6 {
        Some(ReplayIndex {
            executable: PathBuf::from(&args[4]), directory: PathBuf::from(&args[5]),
        })
    } else { None };
    let transfer_dir = PathBuf::from(&args[3]);
    ipc::prepare_directory(&transfer_dir)?;
    let transfer_dir = transfer_dir.canonicalize()?;
    let socket = Path::new(&args[2]);
    let run_limit = (std::thread::available_parallelism().map_or(2, NonZeroUsize::get) / 2).clamp(2, 4);
    let budget = match std::env::var("BTE_CHART_RESULT_MB") {
        Ok(value) => value.parse::<usize>().ok().filter(|&mib| mib > 0).and_then(|mib| mib.checked_mul(results::MIB))
            .context("BTE_CHART_RESULT_MB must be a positive whole number of MiB")?,
        Err(_) => results::DEFAULT_BUDGET_MIB * results::MIB,
    };
    let app = Arc::new(App { files, replay_index, run_slots: (Mutex::new(0), Condvar::new()), run_limit,
        results: ResultStore::new(budget, Duration::from_secs(30)), transfer_dir, sequence: AtomicU64::new(0) });
    let listener = ipc::bind(socket)?;
    println!("Rust engine listening on {} with {} instruments", socket.display(), app.files.len());
    for stream in listener.incoming() {
        let stream = stream?;
        let app = app.clone();
        std::thread::spawn(move || {
            if let Err(error) = handle(stream, app) { eprintln!("Engine IPC error: {error:#}"); }
        });
    }
    Ok(())
}

#[cfg(test)]
mod order_retention_test;
