//! Runs the EMA crossover in NautilusTrader's Rust engine, once or several times in one process.
//!
//! nautilus-rust store|stream|loaded SOURCE CATALOG INSTRUMENTS RUNS
//!
//! store   writes the candles in SOURCE to CATALOG, in this engine's own format
//! stream  reads the catalog in chunks through BacktestNode, for data larger than memory
//! loaded  keeps every candle in memory and resets the engine between runs
use std::{
    env,
    fmt::Debug,
    fs::{self, File},
    path::Path,
    str::FromStr,
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use arrow::{array::Int64Array, compute::cast, datatypes::DataType};
use nautilus_backtest::{
    config::{BacktestDataConfig, BacktestEngineConfig, BacktestRunConfig, BacktestVenueConfig, SimulatedVenueConfig},
    engine::BacktestEngine,
    node::BacktestNode,
};
use nautilus_common::{actor::DataActor, cache::CacheConfig, logging::logger::LoggerConfig};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_model::{
    accounts::Account,
    data::{Bar, BarType, DataBatch, NautilusDataType},
    enums::{AccountType, BookType, CurrencyType, OmsType, OrderSide},
    identifiers::{InstrumentId, StrategyId, Symbol, Venue},
    instruments::{CurrencyPair, InstrumentAny},
    orders::Order,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_persistence::{backend::parquet::catalog::ParquetDataCatalog, config::DataCatalogConfig};
use nautilus_portfolio::config::PortfolioConfig;
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde_json::{Value, json};

// NautilusTrader's own Rust examples offer this allocator.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const VENUE: &str = "BINANCE";
const CASH: &str = "100000 USDT";
const QUANTITY: &str = "0.05000000";
const FAST: usize = 20;
const SLOW: usize = 50;
const CHUNK: usize = 100_000;
const MINUTE_NS: u64 = 60_000_000_000;

/// The engine owns its strategies, so they count here.
static SIGNALS: AtomicUsize = AtomicUsize::new(0);

/// NautilusTrader's Rust average starts from the mean of its first candles. Its Python version
/// and our engine start from the first close, and the trades only match with the same start.
struct Average {
    alpha: f64,
    value: Option<f64>,
}

impl Average {
    fn new(period: usize) -> Self {
        Self { alpha: 2.0 / (period as f64 + 1.0), value: None }
    }

    fn update(&mut self, close: f64) -> f64 {
        let value = self.alpha * close + (1.0 - self.alpha) * self.value.unwrap_or(close);
        self.value = Some(value);
        value
    }
}

/// Buys when the fast average crosses above the slow one and sells the position when it crosses below.
struct Crossover {
    core: StrategyCore,
    instrument_id: InstrumentId,
    bar_type: BarType,
    quantity: Quantity,
    fast: Average,
    slow: Average,
    count: usize,
    above: bool,
    below: bool,
}

impl Crossover {
    fn new(name: &str) -> Self {
        Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from(format!("EMA-{name}").as_str())),
                order_id_tag: Some(name.to_string()),
                ..Default::default()
            }),
            instrument_id: instrument_id(name),
            bar_type: bar_type(name),
            quantity: Quantity::from(QUANTITY),
            fast: Average::new(FAST),
            slow: Average::new(SLOW),
            count: 0,
            above: false,
            below: false,
        }
    }
}

nautilus_strategy!(Crossover);

impl Debug for Crossover {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Crossover").field("instrument_id", &self.instrument_id).finish()
    }
}

impl DataActor for Crossover {
    fn on_start(&mut self) -> Result<()> {
        self.subscribe_bars(self.bar_type, None, None);
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> Result<()> {
        let close = bar.close.as_f64();
        let (fast, slow) = (self.fast.update(close), self.slow.update(close));
        self.count += 1;
        let (above, below) = (fast > slow, fast < slow);
        let (up, down) = (above && !self.above, below && !self.below);
        (self.above, self.below) = (above, below);
        // A cross needs the previous candle on the other side, or level with it.
        if !(up || down) || self.count < SLOW {
            return Ok(());
        }
        SIGNALS.fetch_add(1, Ordering::Relaxed);
        let id = self.instrument_id;
        if up {
            if self.portfolio().is_net_flat(&id) {
                let order = self.order().market(id, OrderSide::Buy, self.quantity, None, None, None, None, None, None, None);
                self.submit_order(order, None, None, None)?;
            }
        } else if self.portfolio().is_net_long(&id) {
            self.close_all_positions(id, None, None, None, None, None, None, None)?;
        }
        Ok(())
    }

    fn on_reset(&mut self) -> Result<()> {
        (self.fast, self.slow) = (Average::new(FAST), Average::new(SLOW));
        (self.count, self.above, self.below) = (0, false, false);
        Ok(())
    }
}

fn instrument_id(name: &str) -> InstrumentId {
    InstrumentId::from(format!("{name}.{VENUE}").as_str())
}

fn bar_type(name: &str) -> BarType {
    BarType::from(format!("{name}.{VENUE}-1-MINUTE-LAST-EXTERNAL").as_str())
}

fn fees() -> Result<FeeModelAny> {
    let rate = Decimal::from_str("0.001")?;
    Ok(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(rate, rate)))
}

/// Leaves out what a run without a report does not need.
fn engine_config() -> Result<BacktestEngineConfig> {
    Ok(BacktestEngineConfig {
        logging: LoggerConfig::from_spec("bypass_logging")?,
        bypass_logging: true,
        run_analysis: false,
        cache: Some(CacheConfig { drop_instruments_on_reset: false, ..Default::default() }),
        portfolio: Some(PortfolioConfig { equity_curve: false, ..Default::default() }),
        ..Default::default()
    })
}

fn emit(kind: &str, mut values: Value) {
    values["kind"] = kind.into();
    println!("{values}");
}

fn milliseconds(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

fn outcome(engine: &mut BacktestEngine) -> Result<Value> {
    let cache = engine.kernel_mut().cache();
    let cache = cache.borrow();
    let account = cache.account_for_venue(&Venue::from(VENUE)).context("no account")?;
    let mut equity = account.balance_total(Some(Currency::USDT())).context("no balance")?.as_decimal();
    let open = cache.positions_open(None, None, None, None, None);
    for position in &open {
        let last = cache.bar(&bar_type(position.instrument_id.symbol.as_str())).context("no last bar")?;
        equity += position.quantity.as_decimal() * last.close.as_decimal();
    }
    let orders = cache.orders(None, None, None, None, None);
    let fees: Decimal = orders.iter().flat_map(|order| order.commissions().values().map(|fee| fee.as_decimal()).collect::<Vec<_>>()).sum();
    Ok(json!({
        "signals": SIGNALS.swap(0, Ordering::Relaxed), "orders": orders.len(),
        "fills": orders.iter().map(|order| order.trade_ids().len()).sum::<usize>(),
        "open": open.len(), "equity": equity.to_f64(), "fees": fees.to_f64(),
    }))
}

fn data_config(catalog: &str, names: &[String]) -> Result<BacktestDataConfig> {
    Ok(BacktestDataConfig::builder()
        .data_type(NautilusDataType::Bar)
        .catalog(DataCatalogConfig::new(catalog.to_string(), None, None))
        .bar_types(names.iter().map(|name| bar_type(name).to_string()).collect())
        .build()?)
}

fn finish(number: usize, started: Instant, ready: f64, engine: &mut BacktestEngine) -> Result<()> {
    let run = milliseconds(started);
    let mut values = outcome(engine)?;
    values["number"] = number.into();
    values["setup_ms"] = ready.into();
    values["run_ms"] = run.into();
    emit("run", values);
    Ok(())
}

fn stream(catalog: &str, names: &[String], runs: usize) -> Result<()> {
    for number in 1..=runs {
        let started = Instant::now();
        let venue = BacktestVenueConfig::builder()
            .name(VENUE).oms_type(OmsType::Netting).account_type(AccountType::Cash).book_type(BookType::L1_MBP)
            .starting_balances(vec![CASH.to_string()]).fee_model(fees()?).build()?;
        let config = BacktestRunConfig::builder()
            .id("run".to_string()).engine(engine_config()?).venues(vec![venue]).data(vec![data_config(catalog, names)?])
            .chunk_size(CHUNK).raise_exception(true).dispose_on_completion(false).build()?;
        let mut node = BacktestNode::new(vec![config])?;
        node.build()?;
        let engine = node.get_engine_mut("run").context("no engine")?;
        for name in names {
            engine.add_strategy(Crossover::new(name))?;
        }
        let ready = milliseconds(started);
        node.run()?;
        finish(number, started, ready, node.get_engine_mut("run").context("no engine")?)?;
        node.dispose();
    }
    Ok(())
}

fn loaded(catalog: &str, names: &[String], runs: usize) -> Result<()> {
    let mut started = Instant::now();
    let mut engine = BacktestEngine::new(engine_config()?)?;
    engine.add_venue(SimulatedVenueConfig::builder()
        .venue(Venue::from(VENUE)).oms_type(OmsType::Netting).account_type(AccountType::Cash).book_type(BookType::L1_MBP)
        .starting_balances(vec![Money::from(CASH)]).fee_model(fees()?.into()).build()?)?;
    for name in names {
        engine.add_instrument(&instrument(name)?)?;
        let data = BacktestNode::load_data_config(&data_config(catalog, std::slice::from_ref(name))?, None, None)?;
        for batch in DataBatch::from_data_vec_grouped(&data)? {
            engine.add_data_batch(batch, None, false, false)?;
        }
        engine.add_strategy(Crossover::new(name))?;
    }
    engine.sort_data();
    emit("loaded", json!({"ms": milliseconds(started)}));
    for number in 1..=runs {
        if number > 1 {
            started = Instant::now();
            engine.reset()?;
        }
        let ready = milliseconds(started);
        engine.run(None, None, None, false)?;
        // The first run includes loading, as it does in the other modes.
        finish(number, started, ready, &mut engine)?;
    }
    Ok(())
}

fn instrument(name: &str) -> Result<InstrumentAny> {
    let base = Currency::new(name.trim_end_matches("USDT"), 8, 0, name, CurrencyType::Crypto);
    Currency::register(base, false)?;
    Ok(InstrumentAny::CurrencyPair(CurrencyPair::builder()
        .instrument_id(instrument_id(name)).raw_symbol(Symbol::from(name)).base_currency(base).quote_currency(Currency::USDT())
        .price_precision(8).size_precision(8).price_increment(Price::from("0.00000001"))
        .size_increment(Quantity::from("0.00000001")).ts_event(0.into()).ts_init(0.into()).build()?))
}

/// The source holds integers scaled by 1e8. Nautilus holds integers scaled by 1e9.
fn bars(source: &Path, name: &str) -> Result<Vec<Bar>> {
    let mut months = fs::read_dir(source.join(name))?.map(|entry| Ok(entry?.path())).collect::<Result<Vec<_>>>()?;
    months.sort();
    let readers = months.iter().map(|path| Ok(ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?)).collect::<Result<Vec<_>>>()?;
    let bases = readers.first().context("no candles")?.schema().metadata().get("row_group_bases_ms").context("no start time")?.clone();
    let first: u64 = bases.trim_matches(['[', ']']).split(',').next().context("no start time")?.trim().parse::<u64>()? * 1_000_000;
    let kind = bar_type(name);
    let mut bars = Vec::new();
    for reader in readers { for batch in reader.build()? {
        let batch = batch?;
        let columns = ["open", "high", "low", "close", "volume"].map(|column| {
            let values = cast(batch.column_by_name(column).expect("a candle column"), &DataType::Int64).expect("integers");
            values.as_any().downcast_ref::<Int64Array>().expect("integers").clone()
        });
        for row in 0..batch.num_rows() {
            let price = |column: usize| Price::from_raw(columns[column].value(row) * 10, 8);
            // Both engines stamp a candle with its closing time.
            let time = first + (bars.len() as u64 + 1) * MINUTE_NS;
            bars.push(Bar::new(kind, price(0), price(1), price(2), price(3),
                Quantity::from_raw(columns[4].value(row) as u64 * 10, 8), time.into(), time.into()));
        }
    } }
    Ok(bars)
}

fn store(source: &Path, catalog: &str, names: &[String]) -> Result<()> {
    ensure!(!Path::new(catalog).exists(), "{catalog} already exists. Delete it to store the data again.");
    fs::create_dir_all(catalog)?;
    let target = ParquetDataCatalog::builder().uri(catalog).build()?;
    let (mut writing, mut total) = (0.0, 0);
    for name in names {
        let bars = bars(source, name)?;
        let started = Instant::now();
        target.write_instruments(vec![instrument(name)?])?;
        target.write_to_parquet(&bars, None, None, None)?;
        writing += started.elapsed().as_secs_f64();
        total += bars.len();
    }
    emit("stored", json!({"bars": total, "write_seconds": writing}));
    Ok(())
}

fn main() -> Result<()> {
    let options: Vec<String> = env::args().skip(1).collect();
    let [mode, source, catalog, count, runs] = options.as_slice() else {
        anyhow::bail!("usage: nautilus-rust store|stream|loaded SOURCE CATALOG INSTRUMENTS RUNS");
    };
    let (count, runs, source) = (count.parse::<usize>()?, runs.parse()?, Path::new(source));
    let mut names: Vec<String> = fs::read_dir(source)?
        .filter_map(|entry| Some(entry.ok()?.file_name().to_str()?.to_string())).collect();
    names.sort();
    // BTCUSDT alone, or the first instruments in name order.
    if count == 1 { names = vec!["BTCUSDT".to_string()] } else { names.truncate(count) }
    emit("ready", json!({}));
    match mode.as_str() {
        "store" => store(source, catalog, &names),
        "stream" => stream(catalog, &names, runs),
        "loaded" => loaded(catalog, &names, runs),
        _ => anyhow::bail!("unknown mode {mode}"),
    }
}
