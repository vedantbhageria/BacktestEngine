//! Shared end-to-end execution benchmark for candle and sparse trade sources.

use anyhow::{Context, Result, ensure};
use backtest_engine::event_engine::{IndicatorProducer, SnapshotBlock, SnapshotBlockProducer, SnapshotView, Strategy, DEFAULT_EVENT_BLOCK_CAPACITY, DEFAULT_TIMESTAMPS_PER_BLOCK};
use backtest_engine::execution::{CandleModel, ExecutionConfig, ExecutionUnits, LiquidityModel};
use backtest_engine::indicator_plan::{IndicatorPlan, IndicatorRequest, IndicatorSpec, IndicatorUsage, IndicatorValue};
use backtest_engine::market::MarketRegistry;
use backtest_engine::margin::{MarginModel, MarginTier, Money, PortfolioMarginGroup};
use backtest_engine::order::{OrderActions, OrderId, OrderKind, OrderRequest, OrderStatus, OrderUpdate, ReportKind, Side};
use backtest_engine::portfolio::{CollateralAccount, CollateralMode, InstrumentRisk, PortfolioConfig};
use backtest_engine::sandbox::{CommunicationSettings, ExecutionConditions, SandboxSettings};
use backtest_engine::spsc::{self, WaitPolicy, DEFAULT_WAIT_POLICY};
use serde::Serialize;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn full_plan(rolling_weighted: bool) -> IndicatorPlan {
    let n = |value| NonZeroUsize::new(value).unwrap();
    let lookback = 100;
    let weights: Arc<[f64]> = (1..=lookback).map(|i| i as f64 / (lookback * (lookback + 1) / 2) as f64).collect::<Vec<_>>().into();
    let weighted = if rolling_weighted { IndicatorSpec::WeightedMovingAverage(n(lookback)) }
                   else { IndicatorSpec::WeightedSum(weights) };
    let specs = vec![
        IndicatorSpec::Sma(n(20)), IndicatorSpec::Ema(n(20)), IndicatorSpec::Ema(n(50)),
        IndicatorSpec::Rsi(n(14)), IndicatorSpec::Atr(n(14)), IndicatorSpec::CrossAbove { left: 1, right: 2 },
        IndicatorSpec::Sma(n(lookback)), weighted, IndicatorSpec::WeightedMovingAverage(n(lookback)),
        IndicatorSpec::HighestHigh(n(lookback)), IndicatorSpec::LowestLow(n(lookback)), IndicatorSpec::RateOfChange(n(lookback)),
        IndicatorSpec::BollingerBands { period: n(lookback), deviations: 2.0 }, IndicatorSpec::BarVwap(n(lookback)),
    ];
    IndicatorPlan::new(specs.into_iter().enumerate().map(|(i, spec)| IndicatorRequest {
        spec, usage: if i < 6 { IndicatorUsage::Strategy } else { IndicatorUsage::Optional },
    }).collect()).unwrap()
}

#[path = "replay_comparison.rs"]
mod comparison;
#[allow(unused_imports)]
pub use comparison::{compare, Scheduled, Output};

pub trait Feed: Sync {
    fn max_batch_events(&self) -> usize;
    fn events(&self) -> usize;
    fn timestamps(&self) -> usize;
    fn opening_events(&self) -> usize { 0 }
    fn opening_batches(&self) -> usize { 0 }
    fn produce(&self, producer: &mut IndicatorProducer, tx: &mut SnapshotBlockProducer) -> Result<()>;
}

const ORDER_INTERVAL: u64 = 256;
const ORDER_LOTS: u64 = 50;
const PRICE_TICK: f64 = 0.00000001;

#[derive(Default)]
struct ExecutionStrategy {
    enabled: bool,
    observations: Vec<u64>,
    latest: Vec<Option<OrderId>>,
    event_order: u64,
    checksum: u64,
    crossovers: u64,
    fill_reports: u64,
    partial_reports: u64,
    report_checksum: u64,
    cash_cancellations: u64,
}

impl ExecutionStrategy {
    fn new(enabled: bool, instruments: usize) -> Self {
        Self { enabled, observations: vec![0; instruments], latest: vec![None; instruments], ..Self::default() }
    }
}

impl Strategy for ExecutionStrategy {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
        for event in view.iter() {
            let id = event.instrument.slot as usize;
            self.event_order = self.event_order.rotate_left(11)
                .wrapping_add(view.timestamp_ns() as u64 ^ (id as u64).rotate_left(23) ^ event.bar.open.to_bits());
            let close = event.bar.close;
            let fast = event.indicators[1].as_scalar().expect("Initialized EMA");
            let slow = event.indicators[2].as_scalar().expect("Initialized EMA");
            self.crossovers += u64::from(event.indicators[5] == IndicatorValue::Signal(true));
            self.checksum = self.checksum.rotate_left(7).wrapping_add(close.to_bits() ^ fast.to_bits().rotate_left(17)
                ^ slow.to_bits().rotate_left(27) ^ id as u64 ^ view.timestamp_ns() as u64);
            self.observations[id] += 1;
            let observation = self.observations[id];
            if !self.enabled || observation % ORDER_INTERVAL != 0 { continue; }
            if let Some(order) = self.latest[id] {
                if orders.order(order).is_some_and(|record| !record.status.is_terminal()) {
                    orders.cancel(order).unwrap();
                    continue;
                }
            }
            let iteration = observation / ORDER_INTERVAL;
            let side = if iteration % 2 == 0 { Side::Buy } else { Side::Sell };
            let kind = if iteration % 3 == 0 {
                let reference = if side == Side::Buy { close * 0.998 } else { close * 1.002 };
                OrderKind::Limit { price_ticks: (reference / PRICE_TICK).round().max(1.0) as i64 }
            } else { OrderKind::Market };
            let order = orders.submit(OrderRequest { instrument: event.instrument, side, quantity_lots: ORDER_LOTS, kind }).unwrap();
            self.latest[id] = Some(order);
        }
    }

    fn on_order_update(&mut self, update: &OrderUpdate, _: &mut OrderActions<'_>) {
        let mut fingerprint = update.order.id.value() ^ update.report.sequence.rotate_left(7) ^ update.report.timestamp_ns as u64;
        if let ReportKind::Fill(fill) = update.report.kind {
            self.fill_reports += 1;
            self.partial_reports += u64::from(update.order.status == OrderStatus::PartiallyFilled);
            fingerprint ^= fill.quantity_lots.rotate_left(13) ^ (fill.price_ticks as u64).rotate_left(29);
        }
        self.cash_cancellations += u64::from(update.report.kind == ReportKind::CancelledForCash);
        self.report_checksum = self.report_checksum.rotate_left(5).wrapping_add(fingerprint);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
struct Outcome {
    events: u64,
    timestamps: u64,
    opening_events: u64,
    opening_batches: u64,
    indicator_checksum: u64,
    crossovers: u64,
    orders: usize,
    filled_orders: usize,
    cancelled_orders: usize,
    open_orders: usize,
    fill_reports: u64,
    partial_reports: u64,
    filled_lots: u64,
    report_checksum: u64,
    cash_cancellations: u64,
    rejected_orders: usize,
    account_count: usize,
    cash: Money,
    equity: Money,
    realized_pnl: Money,
    unrealized_derivative: Money,
    fees: Money,
    used_initial: Money,
    used_maintenance: Money,
    reserved_cash: Money,
    reserved_margin: Money,
    reserved_fees: Money,
    breached_accounts: usize,
}

#[derive(Serialize)]
struct Measurement {
    mode: &'static str,
    seconds: f64,
    cpu_seconds: Option<f64>,
    average_cpu_cores: Option<f64>,
    wait_policy: &'static str,
    timestamps_per_block: usize,
    queue_blocks: usize,
    publications: usize,
    queue_payload_bytes: usize,
    outcome: Outcome,
}

#[derive(Clone, Copy)]
struct QueueShape { blocks: usize, timestamps: usize, wait: WaitPolicy }

const DEFAULT_QUEUE: QueueShape = QueueShape { blocks: DEFAULT_EVENT_BLOCK_CAPACITY, timestamps: DEFAULT_TIMESTAMPS_PER_BLOCK, wait: DEFAULT_WAIT_POLICY };
const SINGLE_TIMESTAMP_REFERENCE: QueueShape = QueueShape { blocks: 64, timestamps: 1, wait: DEFAULT_WAIT_POLICY };

fn wait_name(policy: WaitPolicy) -> &'static str {
    match policy { WaitPolicy::Spin => "spin", WaitPolicy::Yield => "yield", WaitPolicy::Adaptive { .. } => "adaptive" }
}

#[cfg(unix)]
fn process_cpu_seconds() -> Option<f64> {
    let mut value = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: clock_gettime writes a timespec through a valid mutable pointer.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut value) };
    (status == 0).then(|| value.tv_sec as f64 + value.tv_nsec as f64 * 1e-9)
}

#[cfg(windows)]
fn process_cpu_seconds() -> Option<f64> {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut std::ffi::c_void;
        fn GetProcessTimes(process: *mut std::ffi::c_void, created: *mut u64, exited: *mut u64,
                           kernel: *mut u64, user: *mut u64) -> i32;
    }
    let (mut created, mut exited, mut kernel, mut user) = (0, 0, 0, 0);
    // FILETIME is two 32-bit words, in little-endian 100 ns units on Windows.
    let ok = unsafe { GetProcessTimes(GetCurrentProcess(), &mut created, &mut exited, &mut kernel, &mut user) };
    (ok != 0).then(|| (kernel + user) as f64 * 1e-7)
}

#[cfg(not(any(unix, windows)))]
fn process_cpu_seconds() -> Option<f64> { None }

fn elapsed_cpu(start: Option<f64>) -> Option<f64> {
    Some((process_cpu_seconds()? - start?).max(0.0))
}

fn replay_settings(feed: &impl Feed, mode: &'static str, portfolio: Option<PortfolioConfig>, shape: QueueShape) -> SandboxSettings {
    let liquidity = if mode == "fixed_liquidity" { LiquidityModel::FixedLots(20) }
        else { LiquidityModel::VolumeParticipation { percent: 10.0, missing_trade_lots: Some(200) } };
    SandboxSettings {
        execution_conditions: ExecutionConditions {
            simulator: ExecutionConfig {
                liquidity, units: ExecutionUnits { price_tick: PRICE_TICK, quantity_lot: 0.001 },
                candle: if feed.opening_events() != 0 { CandleModel::PreviousVolumeAtOpen } else { CandleModel::CompletedVolume },
                latency_ns: if feed.opening_events() != 0 { 0 } else { ExecutionConfig::default().latency_ns },
                ..ExecutionConfig::default()
            },
            ..ExecutionConditions::default()
        },
        portfolio_and_margin: portfolio,
        risk_limits: Vec::new(),
        communication: CommunicationSettings { timestamps_per_block: shape.timestamps, queue_blocks: shape.blocks, waiting: shape.wait },
    }
}

fn measure(feed: &impl Feed, registry: &MarketRegistry, mode: &'static str, portfolio: Option<PortfolioConfig>, shape: QueueShape) -> Result<Measurement> {
    let plan = full_plan(false);
    let count = plan.requests().len();
    let enabled = mode != "baseline";
    let instruments = registry.markets().iter().map(|market| market.len()).sum();
    let mut producer = IndicatorProducer::new(&plan, registry);
    let strategy = ExecutionStrategy::new(enabled, instruments);
    let settings = replay_settings(feed, mode, portfolio, shape);
    let (mut engine, mut simulator) = settings.create_engine(registry, count, strategy)?;
    if enabled {
        engine.reserve_orders((feed.events() - feed.opening_events()) / ORDER_INTERVAL as usize + instruments, instruments);
        simulator.reserve_per_instrument(1, 0);
    }
    let queue_payload_bytes = SnapshotBlock::new(shape.timestamps, feed.max_batch_events(), count)
        .allocated_payload_bytes().checked_mul(shape.blocks).context("Queue allocation size overflow")?;
    let (mut tx, mut rx) = settings.event_channel(feed.max_batch_events(), count)
        .map_err(|_| anyhow::anyhow!("Invalid block queue capacity"))?;
    let mut publications = 0;
    let cpu_started = process_cpu_seconds();
    let started = Instant::now();
    std::thread::scope(|scope| -> Result<()> {
        let handle = scope.spawn(move || feed.produce(&mut producer, &mut tx));
        // The selected processing function is chosen once before replay.
        let consumer_result = if enabled {
            (|| -> Result<()> {
                while let Some(result) = rx.receive_mut(|block| {
                    publications += 1;
                    engine.process_block_with_simulator(block, &mut simulator)
                }) {
                    result?;
                }
                Ok(())
            })()
        } else {
            (|| -> Result<()> {
                while let Some(result) = rx.receive_mut(|block| {
                    publications += 1;
                    engine.process_block(block)
                }) { result?; }
                Ok(())
            })()
        };
        drop(rx);
        let producer_result = handle.join().map_err(|_| anyhow::anyhow!("Execution producer panicked"))?;
        consumer_result?;
        producer_result
    })?;
    let seconds = started.elapsed().as_secs_f64();
    let cpu_seconds = elapsed_cpu(cpu_started);
    let outcome = validate(feed, &engine, enabled)?;
    ensure!(publications == feed.timestamps().div_ceil(shape.timestamps), "Incorrect block publication count");
    Ok(Measurement { mode, seconds, cpu_seconds, average_cpu_cores: cpu_seconds.map(|cpu| cpu / seconds),
                     wait_policy: wait_name(shape.wait), timestamps_per_block: shape.timestamps, queue_blocks: shape.blocks,
                     publications, queue_payload_bytes, outcome })
}

fn validate(feed: &impl Feed, engine: &backtest_engine::event_engine::CentralEventEngine<ExecutionStrategy>, enabled: bool) -> Result<Outcome> {
    let stats = engine.stats();
    let strategy = engine.strategy();
    let orders = engine.orders();
    let mut outcome = Outcome {
        events: stats.events, timestamps: stats.batches, opening_events: stats.opening_events, opening_batches: stats.opening_batches,
        indicator_checksum: strategy.checksum, crossovers: strategy.crossovers,
        orders: orders.len(), filled_orders: orders.iter().filter(|order| order.status == OrderStatus::Filled).count(),
        cancelled_orders: orders.iter().filter(|order| order.status == OrderStatus::Cancelled).count(),
        open_orders: orders.iter().filter(|order| !order.status.is_terminal()).count(),
        fill_reports: strategy.fill_reports, partial_reports: strategy.partial_reports,
        filled_lots: orders.iter().map(|order| order.filled_lots).sum(), report_checksum: strategy.report_checksum,
        cash_cancellations: strategy.cash_cancellations,
        rejected_orders: orders.iter().filter(|order| order.status == OrderStatus::Rejected).count(),
        account_count: 0, cash: 0, equity: 0, realized_pnl: 0, unrealized_derivative: 0, fees: 0,
        used_initial: 0, used_maintenance: 0, reserved_cash: 0, reserved_margin: 0, reserved_fees: 0, breached_accounts: 0,
    };
    if let Some(portfolio) = engine.portfolio() {
        outcome.account_count = portfolio.account_count();
        for id in 0..portfolio.account_count() {
            let account = portfolio.account(id).unwrap();
            outcome.cash += account.cash;
            outcome.equity += account.equity()?;
            outcome.realized_pnl += account.realized_pnl;
            outcome.unrealized_derivative += account.derivative_unrealized;
            outcome.fees += account.fees;
            outcome.used_initial += account.used_initial;
            outcome.used_maintenance += account.used_maintenance;
            outcome.reserved_cash += account.reserved_cash;
            outcome.reserved_margin += account.reserved_margin;
            outcome.reserved_fees += account.reserved_fees;
            outcome.breached_accounts += usize::from(account.maintenance_breach()?);
        }
        ensure!(outcome.used_initial >= outcome.used_maintenance && outcome.reserved_margin >= 0 && outcome.reserved_cash >= 0 && outcome.reserved_fees >= 0,
            "Invalid aggregate margin state");
    }
    ensure!(outcome.events == feed.events() as u64 && outcome.timestamps == feed.timestamps() as u64, "Incomplete execution replay");
    ensure!(outcome.opening_events == feed.opening_events() as u64 && outcome.opening_batches == feed.opening_batches() as u64, "Incomplete opening-event replay");
    ensure!(!enabled || (outcome.orders > 0 && outcome.fill_reports > 0), "Execution workload failed to generate fills");
    Ok(outcome)
}

pub fn benchmark(feed: &impl Feed, registry: &MarketRegistry, dataset: &str, report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    let modes = ["baseline", "volume_participation", "fixed_liquidity"];
    let mut expected = [None; 3];
    let mut measurements = Vec::new();
    let mut indicators = None;
    for round in 0..3 {
        for offset in 0..modes.len() {
            let index = (round + offset) % modes.len();
            let measurement = measure(feed, registry, modes[index], None, DEFAULT_QUEUE)?;
            let outcome = measurement.outcome;
            let indicator_result = (outcome.events, outcome.timestamps, outcome.indicator_checksum, outcome.crossovers);
            if let Some(reference) = indicators { ensure!(indicator_result == reference, "Execution changed indicator replay"); }
            else { indicators = Some(indicator_result); }
            if let Some(reference) = expected[index] { ensure!(outcome == reference, "Execution replay is nondeterministic"); }
            else { expected[index] = Some(outcome); }
            println!("Round {} | {} | {:.3}s | {} orders | {} fills | {} partial | {} filled orders",
                round + 1, measurement.mode, measurement.seconds, outcome.orders, outcome.fill_reports, outcome.partial_reports, outcome.filled_orders);
            measurements.push(measurement);
        }
    }
    std::fs::write(report, serde_json::to_string_pretty(&serde_json::json!({
        "dataset": dataset, "events": feed.events(), "timestamps": feed.timestamps(), "indicators": 14,
        "max_batch_events": feed.max_batch_events(), "queue_slots": DEFAULT_QUEUE.blocks,
        "timestamps_per_block": DEFAULT_QUEUE.timestamps, "rounds": 3,
        "order_interval_per_instrument": ORDER_INTERVAL, "order_quantity_lots": ORDER_LOTS,
        "price_tick": PRICE_TICK, "quantity_lot": 0.001, "latency_ns": 5_000_000,
        "spread_percent": 0.1, "slippage_percent": 0.05, "participation_percent": 10.0,
        "missing_trade_volume_lots": 200, "fixed_liquidity_lots": 20,
        "measurements": measurements
    }))?)?;
    println!("All replay indicators and per-mode order outcomes matched across rounds.");
    Ok(())
}

const MONEY_SCALE: Money = 100_000_000_000;
const STARTING_CASH: Money = 100_000 * MONEY_SCALE;

/// Run one feed in its own process so peak memory includes input preparation.
pub fn sparse_measurement(feed: &impl Feed, registry: &MarketRegistry) -> Result<impl Serialize> {
    measure(feed, registry, "fixed_cross", portfolio_config(registry, "fixed_cross"), DEFAULT_QUEUE)
}

fn portfolio_config(registry: &MarketRegistry, mode: &str) -> Option<PortfolioConfig> {
    if mode == "execution_only" { return None; }
    let count: usize = registry.markets().iter().map(|market| market.len()).sum();
    let isolated = mode == "isolated_fixed";
    let portfolio = mode == "scenario_cross";
    let accounts = if isolated {
        (0..count).map(|id| CollateralAccount {
            name: format!("isolated_{id}"), currency: "USDT".into(), money_scale: MONEY_SCALE,
            initial_cash: STARTING_CASH / count as Money, mode: CollateralMode::Isolated,
        }).collect()
    } else {
        vec![CollateralAccount { name: "cross".into(), currency: "USDT".into(), money_scale: MONEY_SCALE, initial_cash: STARTING_CASH, mode: CollateralMode::Cross }]
    };
    let group_count = count.div_ceil(10);
    let groups = if portfolio {
        (0..group_count).map(|_| PortfolioMarginGroup { account: 0, scenarios: 4 }).collect()
    } else { Vec::new() };
    let models = match mode {
        "cash_spot" => vec![MarginModel::CashSpot],
        "fixed_cross" | "isolated_fixed" => vec![MarginModel::Fixed { initial_bps: 1000, maintenance_bps: 500 }],
        "tiered_cross" => vec![MarginModel::Tiered { tiers: vec![
            MarginTier { upper_notional: Some(1000 * MONEY_SCALE), initial_bps: 1000, maintenance_bps: 500 },
            MarginTier { upper_notional: None, initial_bps: 2000, maintenance_bps: 1000 },
        ] }],
        "scenario_cross" => (0..group_count).map(|group| MarginModel::Portfolio {
            group, initial_shocks_bps: vec![-1500, 1500, -800, 800], maintenance_shocks_bps: vec![-750, 750, -400, 400],
            initial_floor_bps: 200, maintenance_floor_bps: 100,
        }).collect(),
        _ => unreachable!(),
    };
    let mut instruments = Vec::with_capacity(count);
    for (market, definition) in registry.markets().iter().enumerate() {
        for slot in 0..definition.len() {
            let index = instruments.len();
            instruments.push(InstrumentRisk {
                instrument: backtest_engine::market::InstrumentId::new(market as u32, slot as u32),
                account: if isolated { index } else { 0 },
                model: if portfolio { index / 10 } else { 0 },
                price_tick: PRICE_TICK, tick_lot_value: 1, fee_bps: 10, market_order_buffer_bps: 600,
            });
        }
    }
    Some(PortfolioConfig { accounts, models, groups, instruments })
}

/// Compare the same order-generating strategy and simulated execution model
/// with different collateral/margin policies. Rejections can change fills.
pub fn portfolio_benchmark(feed: &impl Feed, registry: &MarketRegistry, dataset: &str, report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    let modes = ["execution_only", "cash_spot", "fixed_cross", "tiered_cross", "isolated_fixed", "scenario_cross"];
    let mut expected = [None; 6];
    let mut measurements = Vec::new();
    let mut indicators = None;
    for round in 0..3 {
        for offset in 0..modes.len() {
            let index = (round + offset) % modes.len();
            let mode = modes[index];
            let measurement = measure(feed, registry, mode, portfolio_config(registry, mode), DEFAULT_QUEUE)?;
            let outcome = measurement.outcome;
            let indicator_result = (outcome.events, outcome.timestamps, outcome.indicator_checksum, outcome.crossovers);
            if let Some(reference) = indicators { ensure!(indicator_result == reference, "Margin changed indicator replay"); }
            else { indicators = Some(indicator_result); }
            if let Some(reference) = expected[index] { ensure!(outcome == reference, "Portfolio replay is nondeterministic"); }
            else { expected[index] = Some(outcome); }
            println!("Round {} | {} | {:.3}s | {} orders | {} rejected | {} fills | {} cash cancellations | equity {:.2} | initial margin {:.2}",
                round + 1, mode, measurement.seconds, outcome.orders, outcome.rejected_orders, outcome.fill_reports, outcome.cash_cancellations,
                outcome.equity as f64 / MONEY_SCALE as f64, outcome.used_initial as f64 / MONEY_SCALE as f64);
            measurements.push(measurement);
        }
    }
    std::fs::write(report, serde_json::to_string_pretty(&serde_json::json!({
        "dataset": dataset, "events": feed.events(), "timestamps": feed.timestamps(), "indicators": 14,
        "opening_events": feed.opening_events(), "opening_batches": feed.opening_batches(),
        "indicator_observations": feed.events() - feed.opening_events(),
        "candle_model": if feed.opening_events() != 0 { "previous_volume_at_open" } else { "completed_volume" },
        "cash_check": "ask_or_mark_reservation_then_actual_fill_affordability",
        "max_batch_events": feed.max_batch_events(), "queue_slots": DEFAULT_QUEUE.blocks,
        "timestamps_per_block": DEFAULT_QUEUE.timestamps, "rounds": 3,
        "money_scale": MONEY_SCALE, "initial_collateral_money_units": STARTING_CASH,
        "order_interval_per_instrument": ORDER_INTERVAL, "order_quantity_lots": ORDER_LOTS,
        "price_tick": PRICE_TICK, "quantity_lot": 0.001, "latency_ns": if feed.opening_events() != 0 { 0 } else { ExecutionConfig::default().latency_ns },
        "spread_percent": 0.1, "slippage_percent": 0.05, "participation_percent": 10.0,
        "missing_trade_volume_lots": 200, "fee_bps": 10, "market_order_buffer_bps": 600,
        "measurements": measurements
    }))?)?;
    println!("All portfolio balances, order outcomes and indicator results matched across repetitions.");
    Ok(())
}

/// Compare publication sizes with the number of buffered timestamp slots held
/// fixed. Also measure the previous 64-slot configuration for context.
pub fn block_benchmark(feed: &impl Feed, registry: &MarketRegistry, dataset: &str, report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    const BUFFERED_TIMESTAMPS: usize = 512;
    let shapes = [
        ("existing_64_slots", SINGLE_TIMESTAMP_REFERENCE),
        ("block_1", QueueShape { blocks: BUFFERED_TIMESTAMPS, timestamps: 1, wait: DEFAULT_WAIT_POLICY }),
        ("block_8", QueueShape { blocks: BUFFERED_TIMESTAMPS / 8, timestamps: 8, wait: DEFAULT_WAIT_POLICY }),
        ("block_32", QueueShape { blocks: BUFFERED_TIMESTAMPS / 32, timestamps: 32, wait: DEFAULT_WAIT_POLICY }),
        ("block_64", QueueShape { blocks: BUFFERED_TIMESTAMPS / 64, timestamps: 64, wait: DEFAULT_WAIT_POLICY }),
        ("block_256", QueueShape { blocks: BUFFERED_TIMESTAMPS / 256, timestamps: 256, wait: DEFAULT_WAIT_POLICY }),
    ];
    let mut expected = None;
    let mut measurements = Vec::new();
    for round in 0..3 {
        for offset in 0..shapes.len() {
            let (mode, shape) = shapes[(round + offset) % shapes.len()];
            let measurement = measure(feed, registry, mode, portfolio_config(registry, "fixed_cross"), shape)?;
            if let Some(reference) = expected {
                ensure!(measurement.outcome == reference, "Block size changed indicator, execution or portfolio outcomes");
            } else {
                expected = Some(measurement.outcome);
            }
            println!("Round {} | {} | {:.3}s | {} publications | {} queue bytes | {} fills",
                round + 1, mode, measurement.seconds, measurement.publications, measurement.queue_payload_bytes,
                measurement.outcome.fill_reports);
            measurements.push(measurement);
        }
    }
    std::fs::write(report, serde_json::to_string_pretty(&serde_json::json!({
        "dataset": dataset, "events": feed.events(), "timestamps": feed.timestamps(), "indicators": 14,
        "margin_model": "fixed_cross", "liquidity": "volume_participation",
        "max_batch_events": feed.max_batch_events(), "buffered_timestamps": BUFFERED_TIMESTAMPS, "rounds": 3,
        "measurements": measurements
    }))?)?;
    println!("All block sizes preserved identical indicator, order, fill and portfolio outcomes.");
    Ok(())
}

pub fn wait_benchmark(feed: &impl Feed, registry: &MarketRegistry, dataset: &str, report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    let policies = [WaitPolicy::Spin, WaitPolicy::Yield, DEFAULT_WAIT_POLICY];
    let mut expected = None;
    let mut measurements = Vec::new();
    for round in 0..3 {
        for offset in 0..policies.len() {
            let policy = policies[(round + offset) % policies.len()];
            let name = wait_name(policy);
            let shape = QueueShape { wait: policy, ..DEFAULT_QUEUE };
            let measurement = measure(feed, registry, name, portfolio_config(registry, "fixed_cross"), shape)?;
            if let Some(reference) = expected {
                ensure!(measurement.outcome == reference, "Wait policy changed replay results");
            } else { expected = Some(measurement.outcome); }
            println!("Round {} | {} | {:.3}s | CPU {:.3}s | {:.2} cores | {} publications",
                round + 1, name, measurement.seconds, measurement.cpu_seconds.unwrap_or(f64::NAN),
                measurement.average_cpu_cores.unwrap_or(f64::NAN), measurement.publications);
            measurements.push(measurement);
        }
    }
    std::fs::write(report, serde_json::to_string_pretty(&serde_json::json!({
        "dataset": dataset, "events": feed.events(), "timestamps": feed.timestamps(), "indicators": 14,
        "margin_model": "fixed_cross", "liquidity": "volume_participation", "rounds": 3,
        "timestamps_per_block": DEFAULT_QUEUE.timestamps, "queue_blocks": DEFAULT_QUEUE.blocks,
        "measurements": measurements
    }))?)?;
    println!("All waiting policies preserved identical full-pipeline results.");
    Ok(())
}

#[derive(Serialize)]
struct LatencyMeasurement {
    scenario: &'static str,
    wait_policy: &'static str,
    samples: usize,
    seconds: f64,
    cpu_seconds: Option<f64>,
    average_cpu_cores: Option<f64>,
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
    max_ns: u64,
}

fn measure_latency(policy: WaitPolicy, scenario: &'static str, samples: usize, interval: Duration) -> Result<LatencyMeasurement> {
    let (mut tx, mut rx) = spsc::channel_with_wait(DEFAULT_EVENT_BLOCK_CAPACITY, policy, || (0_usize, Instant::now()))
        .map_err(|_| anyhow::anyhow!("Invalid latency queue"))?;
    let mut timings = Vec::<u64>::with_capacity(samples);
    let cpu_started = process_cpu_seconds();
    let started = Instant::now();
    std::thread::scope(|scope| -> Result<()> {
        let producer = scope.spawn(move || -> Result<()> {
            for sequence in 0..samples {
                if !interval.is_zero() { std::thread::sleep(interval); }
                tx.publish(|slot| {
                    *slot = (sequence, Instant::now());
                    Ok::<_, std::convert::Infallible>(())
                }).map_err(|error| anyhow::anyhow!("Latency producer failed: {error:?}"))?;
            }
            Ok(())
        });
        let consumer_result = (|| -> Result<()> {
            while let Some((sequence, delay)) = rx.receive(|slot| (slot.0, slot.1.elapsed())) {
                ensure!(sequence == timings.len(), "Queue latency sequence mismatch");
                timings.push(delay.as_nanos().min(u64::MAX as u128) as u64);
            }
            Ok(())
        })();
        drop(rx);
        let producer_result = producer.join().map_err(|_| anyhow::anyhow!("Latency producer panicked"))?;
        consumer_result?;
        producer_result
    })?;
    let seconds = started.elapsed().as_secs_f64();
    let cpu_seconds = elapsed_cpu(cpu_started);
    ensure!(timings.len() == samples, "Missing latency samples");
    timings.sort_unstable();
    let percentile = |per_mille: usize| timings[(timings.len() * per_mille).div_ceil(1000).saturating_sub(1)];
    Ok(LatencyMeasurement {
        scenario, wait_policy: wait_name(policy), samples, seconds, cpu_seconds,
        average_cpu_cores: cpu_seconds.map(|cpu| cpu / seconds),
        p50_ns: percentile(500), p95_ns: percentile(950), p99_ns: percentile(990), p999_ns: percentile(999),
        max_ns: *timings.last().unwrap(),
    })
}

/// Isolate synchronization latency from indicator work and execution. One
/// scenario is saturated; the other injects on-demand messages after 1 ms gaps.
pub fn latency_benchmark(report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    let policies = [WaitPolicy::Spin, WaitPolicy::Yield, DEFAULT_WAIT_POLICY];
    let mut measurements = Vec::new();
    for (scenario, samples, interval) in [
        ("saturated", 500_000, Duration::ZERO),
        ("intermittent_1ms", 2_000, Duration::from_millis(1)),
    ] {
        for round in 0..3 {
            for offset in 0..policies.len() {
                let measurement = measure_latency(policies[(round + offset) % policies.len()], scenario, samples, interval)?;
                println!("{} | round {} | {} | p50 {:.3}us | p99 {:.3}us | CPU {:.3}s | {:.3} cores",
                    scenario, round + 1, measurement.wait_policy, measurement.p50_ns as f64 / 1000.0,
                    measurement.p99_ns as f64 / 1000.0, measurement.cpu_seconds.unwrap_or(f64::NAN),
                    measurement.average_cpu_cores.unwrap_or(f64::NAN));
                measurements.push(measurement);
            }
        }
    }
    std::fs::write(report, serde_json::to_string_pretty(&serde_json::json!({
        "queue_blocks": DEFAULT_EVENT_BLOCK_CAPACITY, "rounds": 3,
        "latency_definition": "Instant immediately before publication to consumer receipt; includes FIFO residency",
        "measurements": measurements
    }))?)?;
    Ok(())
}
