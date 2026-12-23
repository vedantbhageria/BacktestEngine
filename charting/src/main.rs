//! Unix-domain-socket adapter for the Rust backtest engine.
//! Historical replay uses the same producer, snapshots, strategy and
//! execution/portfolio path as the other sandbox workloads.

use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Float64Array, Int8Array, Int64Array, RecordBatch, UInt32Array, UInt64Array};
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
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use prost::Message;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::num::NonZeroUsize;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

mod control;
use control::{Operation, Reply, Request};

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
    candles: Vec<Arc<Vec<Bar>>>,
    series: Vec<InstrumentSeries>,
    equity: Vec<f64>,
    positions: Vec<f64>,
    summary: Summary,
    total_bars: usize,
}

#[derive(Serialize)]
struct RunResponse<'a> {
    run_id: &'a str,
    symbols: &'a [String],
    fast: usize,
    slow: usize,
    quantity: f64,
    interval_ms: i64,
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

struct EmaCrossover {
    series: Vec<InstrumentSeries>,
    equity: Vec<f64>,
    signals: usize,
    fill_count: usize,
    slow: usize,
    quantity_lots: u64,
    working: Vec<Option<OrderId>>,
    bars_seen: usize,
}

impl Strategy for EmaCrossover {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
        self.bars_seen += 1;
        let ready = self.bars_seen >= self.slow;
        self.equity.push(orders.portfolio().unwrap().account(0).unwrap().equity().unwrap() as f64 / MONEY_SCALE as f64);
        for event in view.iter() {
            let mut signal = 0;
            if ready && event.indicators[2] == IndicatorValue::Signal(true) { signal = 1; }
            if ready && event.indicators[3] == IndicatorValue::Signal(true) { signal = -1; }
            let series = &mut self.series[event.instrument.slot as usize];
            series.fast.push(event.indicators[0].as_scalar().unwrap_or(f64::NAN));
            series.slow.push(event.indicators[1].as_scalar().unwrap_or(f64::NAN));
            series.signals.push(signal);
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
            self.series[update.order.request.instrument.slot as usize].fills.push(ChartFill {
                time: update.report.timestamp_ns / 1_000_000,
                side: if update.order.request.side == Side::Buy { "buy" } else { "sell" },
                price: fill.price_ticks as f64 * PRICE_TICK,
                quantity: fill.quantity_lots as f64 * QUANTITY_LOT,
                order_id: update.order.id.value(),
            });
        }
    }
}

fn load_candles(path: &Path) -> Result<Vec<Bar>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    let bases: Vec<i64> = serde_json::from_str(builder.schema().metadata().get("row_group_bases_ms").context("Missing row-group bases")?)?;
    ensure!(builder.schema().metadata().get("bar_interval_ms").map(String::as_str) == Some("60000"), "Expected one-minute candles");
    let groups: Vec<usize> = builder.metadata().row_groups().iter().map(|group| group.num_rows() as usize).collect();
    ensure!(groups.len() == bases.len(), "Invalid row-group metadata");
    let mut candles = Vec::with_capacity(groups.iter().sum());
    for (group, rows) in groups.into_iter().enumerate() {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
            .with_row_groups(vec![group]).with_batch_size(rows).build()?;
        for batch in reader {
            let batch = batch?;
            let offsets = batch.column(0).as_any().downcast_ref::<UInt32Array>().context("Invalid timestamp offsets")?;
            let prices = (1..=4).map(|index| batch.column(index).as_any().downcast_ref::<Int64Array>().context("Invalid price column"))
                .collect::<Result<Vec<_>>>()?;
            let volume = batch.column(5).as_any().downcast_ref::<UInt64Array>().context("Invalid volume column")?;
            for row in 0..batch.num_rows() {
                let timestamp_ns = (bases[group] + i64::from(offsets.value(row)) + 60_000) * 1_000_000;
                ensure!(candles.last().is_none_or(|previous: &Bar| previous.timestamp_ns + INTERVAL_NS == timestamp_ns), "Expected contiguous minute candles");
                candles.push(Bar {
                    timestamp_ns, open: prices[0].value(row) as f64 / PRICE_SCALE,
                    high: prices[1].value(row) as f64 / PRICE_SCALE, low: prices[2].value(row) as f64 / PRICE_SCALE,
                    close: prices[3].value(row) as f64 / PRICE_SCALE, volume: volume.value(row) as f64 / PRICE_SCALE,
                });
            }
        }
    }
    ensure!(!candles.is_empty(), "Empty instrument");
    Ok(candles)
}

fn replay(candles: Vec<Arc<Vec<Bar>>>, symbols: &[String], key: &RunKey) -> Result<ChartRun> {
    let rows = candles[0].len();
    let first = candles[0][0].timestamp_ns;
    ensure!(candles.iter().all(|stream| stream.len() == rows && stream[0].timestamp_ns == first), "Minute instruments must share the same time grid");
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
        series: (0..count).map(|_| InstrumentSeries::new(rows)).collect(),
        equity: Vec::with_capacity(rows), signals: 0, fill_count: 0,
        slow: key.slow, quantity_lots: key.quantity_lots, working: vec![None; count],
        bars_seen: 0,
    };
    let mut producer = IndicatorProducer::new(&plan, &registry);
    let (mut engine, mut simulator) = settings.create_engine(&registry, plan.requests().len(), strategy)?;
    let (mut tx, mut rx) = settings.event_channel(count, plan.requests().len()).map_err(|_| anyhow::anyhow!("Invalid chart event queue"))?;
    let sources = candles.clone();
    std::thread::scope(|scope| -> Result<()> {
        let handle = scope.spawn(move || -> Result<()> {
            let mut index = 0;
            while index < rows * 2 {
                tx.publish(|block| {
                    for _ in 0..block.capacity() {
                        if index == rows * 2 { break; }
                        let row = index / 2;
                        let closing = sources[0][row].timestamp_ns;
                        let opening = closing - INTERVAL_NS;
                        if index % 2 == 0 {
                            let input = instruments.iter().copied().zip(sources.iter().map(|stream| stream[row].open));
                            block.append(|slot| producer.fill_opens(slot, opening, input))?;
                        } else {
                            let input = instruments.iter().copied().zip(sources.iter().map(|stream| stream[row]));
                            block.append(|slot| producer.fill_candles(slot, opening, closing, input))?;
                        }
                        index += 1;
                    }
                    Ok(())
                }).map_err(|error| anyhow::anyhow!("Chart producer failed: {error:?}"))?;
            }
            Ok(())
        });
        let consumed = (|| -> Result<()> {
            while let Some(result) = rx.receive_mut(|block| engine.process_block_with_simulator(block, &mut simulator)) { result?; }
            Ok(())
        })();
        drop(rx);
        let produced = handle.join().map_err(|_| anyhow::anyhow!("Chart producer panicked"))?;
        consumed?;
        produced
    })?;
    let strategy = engine.strategy();
    let portfolio = engine.portfolio().unwrap();
    let balance = portfolio.account(0).unwrap();
    let summary = Summary {
        initial_equity: STARTING_CASH as f64 / MONEY_SCALE as f64,
        final_equity: balance.equity()? as f64 / MONEY_SCALE as f64, cash: balance.cash as f64 / MONEY_SCALE as f64,
        open_positions: portfolio.quantity_lots(0).unwrap().iter().filter(|&&quantity| quantity != 0).count(),
        realized_pnl: balance.realized_pnl as f64 / MONEY_SCALE as f64, fees: balance.fees as f64 / MONEY_SCALE as f64,
        signals: strategy.signals, orders: engine.orders().len(),
        rejected_orders: engine.orders().iter().filter(|order| order.status == backtest_engine::order::OrderStatus::Rejected).count(),
        fills: strategy.fill_count,
    };
    ensure!(strategy.equity.len() == rows && strategy.series.iter().all(|series| series.fast.len() == rows)
        && engine.stats().opening_events as usize == total_bars && engine.stats().events as usize == total_bars * 2, "Incomplete replay");
    let positions = portfolio.quantity_lots(0).unwrap().iter().map(|&lots| lots as f64 * QUANTITY_LOT).collect();
    let strategy = engine.into_strategy();
    Ok(ChartRun { candles, series: strategy.series, equity: strategy.equity, positions, summary, total_bars })
}

struct App {
    files: BTreeMap<String, PathBuf>,
    cache: Mutex<BTreeMap<String, Arc<Vec<Bar>>>>,
    replay_index: Option<ReplayIndex>,
    runs: Mutex<VecDeque<(String, Arc<StoredRun>)>>,
    transfer_dir: PathBuf,
    sequence: AtomicU64,
}

struct StoredRun {
    symbols: Vec<String>,
    result: ChartRun,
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

impl App {
    fn candles(&self, symbol: &str) -> Result<Arc<Vec<Bar>>> {
        let path = self.files.get(symbol).context("Unknown instrument")?;
        if let Some(candles) = self.cache.lock().unwrap_or_else(|e| e.into_inner()).get(symbol).cloned() {
            return Ok(candles);
        }
        let candles = Arc::new(load_candles(path)?);
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        Ok(cache.entry(symbol.to_owned()).or_insert(candles).clone())
    }

    fn universe(&self, symbols: &[String]) -> Result<Vec<Arc<Vec<Bar>>>> {
        let workers = std::thread::available_parallelism().map_or(1, NonZeroUsize::get).min(symbols.len());
        if workers == 1 { return symbols.iter().map(|symbol| self.candles(symbol)).collect(); }
        std::thread::scope(|scope| {
            let handles: Vec<_> = symbols.chunks(symbols.len().div_ceil(workers)).map(|chunk| {
                scope.spawn(move || chunk.iter().map(|symbol| self.candles(symbol)).collect::<Result<Vec<_>>>())
            }).collect();
            let mut streams = Vec::with_capacity(symbols.len());
            for handle in handles {
                streams.extend(handle.join().map_err(|_| anyhow::anyhow!("Candle loader panicked"))??);
            }
            Ok(streams)
        })
    }
}

fn backtest(app: &App, request: &Request) -> Result<Vec<u8>> {
    let started = Instant::now();
    let symbol = request.universe.clone();
    let fast = request.fast as usize;
    let slow = request.slow as usize;
    let quantity_lots = request.quantity_lots;
    ensure!(fast > 0 && fast < slow && slow <= 10_000, "EMA periods must satisfy 1 ≤ fast < slow ≤ 10,000");
    ensure!((1..=1_000_000).contains(&quantity_lots), "Invalid order quantity");
    let key = RunKey { symbol, fast, slow, quantity_lots };
    let symbols: Vec<String> = if key.symbol == "ALL" { app.files.keys().cloned().collect() } else { vec![key.symbol.clone()] };
    let candles = app.universe(&symbols)?;
    let run = replay(candles, &symbols, &key)?;
    let slippage_percent = match ExecutionConfig::default().slippage {
        SlippageModel::FixedPercent(percent) => percent, SlippageModel::None => 0.0,
    };
    let compute_ms = started.elapsed().as_secs_f64() * 1000.0;
    let run_id = format!("{}-{}", SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
        app.sequence.fetch_add(1, Ordering::Relaxed));
    let response = serde_json::to_vec(&RunResponse {
        run_id: &run_id, symbols: &symbols, fast, slow, quantity: quantity_lots as f64 * QUANTITY_LOT,
        interval_ms: 60_000, total_bars: run.total_bars, instrument_count: symbols.len(), slippage_percent,
        compute_ms, summary: &run.summary,
    })?;
    let mut runs = app.runs.lock().unwrap_or_else(|error| error.into_inner());
    runs.push_back((run_id, Arc::new(StoredRun { symbols, result: run })));
    // Bound the result store while allowing existing readers to finish.
    while runs.len() > 3 { runs.pop_front(); }
    Ok(response)
}

fn chart_data(app: &App, request: &Request) -> Result<Reply> {
    let stored = app.runs.lock().unwrap_or_else(|e| e.into_inner()).iter()
        .find(|(id, _)| id == &request.run_id).map(|(_, run)| run.clone())
        .context("Backtest result expired or unknown; run the strategy again")?;
    let slot = stored.symbols.iter().position(|symbol| symbol == &request.symbol)
        .context("Instrument is outside this backtest universe")?;
    let run = &stored.result;
    let source = &run.candles[slot];
    let series = &run.series[slot];
    let (start, end) = if request.rows > 0 {
        let start = usize::try_from(request.offset)?;
        ensure!(start < source.len(), "Chart offset outside result");
        (start, start.saturating_add(request.rows as usize).min(source.len()))
    } else {
        ensure!((1..=91).contains(&request.days), "Invalid chart range");
        (source.len().saturating_sub(request.days as usize * 1440), source.len())
    };
    let bars = &source[start..end];
    let first_time = (bars[0].timestamp_ns - INTERVAL_NS) / 1_000_000;
    let last_time = (bars[bars.len() - 1].timestamp_ns - INTERVAL_NS) / 1_000_000;
    let fills = &series.fills[series.fills.partition_point(|fill| fill.time < first_time)
        ..series.fills.partition_point(|fill| fill.time <= last_time)];
    let chart_metadata = serde_json::to_string(&serde_json::json!({
        "symbol": request.symbol, "position": run.positions[slot], "fills": fills,
        "run_id": request.run_id, "offset": start, "total_rows": source.len()
    }))?;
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
    let path = app.transfer_dir.join(format!("chart-{}-{}.arrow", std::process::id(),
        app.sequence.fetch_add(1, Ordering::Relaxed)));
    let file = OpenOptions::new().write(true).create_new(true).open(&path)?;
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
    Ok(Reply { version: 1, arrow_bytes: fs::metadata(&path)?.len(),
        arrow_path: path.to_string_lossy().into_owned(), ..Reply::default() })
}

fn dispatch(app: &App, request: Request) -> Result<Reply> {
    ensure!(request.version == 1, "Unsupported command protocol version");
    let metadata_json = match Operation::try_from(request.operation)? {
        Operation::ListSymbols => serde_json::to_vec(&app.files.keys().collect::<Vec<_>>())?,
        Operation::RunBacktest => backtest(app, &request)?,
        Operation::GetChartData => return chart_data(app, &request),
        Operation::ClearReplayIndex => app.replay_index.as_ref().context("Replay index is not configured")?.clear()?,
        Operation::Unspecified => anyhow::bail!("Missing operation"),
    };
    Ok(Reply { version: 1, metadata_json, ..Reply::default() })
}

fn handle(mut stream: UnixStream, app: &App) -> Result<()> {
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
        let response = match Request::decode(payload.as_slice()).map_err(anyhow::Error::from)
            .and_then(|request| dispatch(app, request)) {
            Ok(response) => response,
            Err(error) => Reply { version: 1, error: error.to_string(), ..Reply::default() },
        };
        let bytes = response.encode_to_vec();
        if let Err(error) = stream.write_all(&(bytes.len() as u32).to_le_bytes()).and_then(|_| stream.write_all(&bytes)) {
            if !response.arrow_path.is_empty() { let _ = fs::remove_file(&response.arrow_path); }
            return Err(error.into());
        }
    }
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
    fs::create_dir_all(&transfer_dir)?;
    fs::set_permissions(&transfer_dir, fs::Permissions::from_mode(0o700))?;
    let transfer_dir = transfer_dir.canonicalize()?;
    let socket = Path::new(&args[2]);
    if socket.exists() {
        ensure!(fs::symlink_metadata(socket)?.file_type().is_socket() && UnixStream::connect(socket).is_err(), "Socket is already in use");
        fs::remove_file(socket)?;
    }
    let app = Arc::new(App { files, cache: Mutex::new(BTreeMap::new()), replay_index,
        runs: Mutex::new(VecDeque::new()), transfer_dir, sequence: AtomicU64::new(0) });
    let listener = UnixListener::bind(socket)?;
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600))?;
    println!("Rust engine listening on {} with {} instruments", socket.display(), app.files.len());
    for stream in listener.incoming() {
        let stream = stream?;
        let app = app.clone();
        std::thread::spawn(move || {
            if let Err(error) = handle(stream, &app) { eprintln!("Engine IPC error: {error:#}"); }
        });
    }
    Ok(())
}
