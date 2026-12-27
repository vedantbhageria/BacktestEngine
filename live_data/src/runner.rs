//! Runs one strategy on the events from its own inbox.

use backtest_engine::event_engine::{CentralEventEngine, EventError, IndicatorProducer, SnapshotBatch, Strategy};
use backtest_engine::execution::{ExecutionError, ExecutionSimulator};
use backtest_engine::indicator_plan::IndicatorPlan;
use backtest_engine::market::{InstrumentId, MarketRegistry};
use crate::event::{self, Body, LiveEvent};
use crate::hub::{End, Inbox};

/// What a strategy does after the feed lost its connection for a while.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnGap {
    /// Indicators would skip the missing prices, so this is the safe choice.
    Stop,
    Continue,
}

#[derive(Debug)]
pub enum LiveError {
    /// The strategy was too slow and its queue overflowed.
    FellBehind,
    Gap { instrument: InstrumentId, start_ns: i64, end_ns: i64 },
    Engine(ExecutionError),
}

impl std::fmt::Display for LiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for LiveError {}
impl From<ExecutionError> for LiveError { fn from(error: ExecutionError) -> Self { Self::Engine(error) } }
impl From<EventError> for LiveError { fn from(error: EventError) -> Self { Self::Engine(error.into()) } }

/// The strategy, its indicators, its simulated orders and its account. Nothing
/// here is shared with other strategies. The engine and simulator come from
/// `SandboxSettings::create_engine`, as for a backtest.
pub struct StrategyRunner<S> {
    pub engine: CentralEventEngine<S>,
    pub simulator: ExecutionSimulator,
    pub gaps_passed: u64,
    producer: IndicatorProducer,
    batch: SnapshotBatch,
    capacity: usize,
    indicator_count: usize,
    on_gap: OnGap,
}

impl<S: Strategy> StrategyRunner<S> {
    pub fn new(plan: &IndicatorPlan, registry: &MarketRegistry, engine: CentralEventEngine<S>, simulator: ExecutionSimulator, on_gap: OnGap) -> Self {
        let indicator_count = plan.requests().len();
        // Room for every instrument's candle closing at once.
        let capacity = registry.markets().iter().map(|market| market.len()).sum::<usize>().max(1);
        Self { engine, simulator, gaps_passed: 0, producer: IndicatorProducer::new(plan, registry),
               batch: SnapshotBatch::new(capacity, indicator_count), capacity, indicator_count, on_gap }
    }

    /// Returns when the feed finishes. Call it on the strategy's own thread.
    pub fn run(&mut self, inbox: &mut Inbox) -> Result<(), LiveError> {
        let mut moment = Vec::new();
        loop {
            match inbox.receive() {
                Ok(event) => moment.push(event),
                Err(End::FeedFinished) => return Ok(()),
                Err(End::FellBehind) => return Err(LiveError::FellBehind),
            }
            if !moment[moment.len() - 1].more {
                self.process(&moment)?;
                moment.clear();
            }
        }
    }

    /// The hub guarantees that all events share one time and kind.
    fn process(&mut self, moment: &[LiveEvent]) -> Result<(), LiveError> {
        let first = moment[0];
        if moment.len() > self.capacity {
            self.capacity = moment.len().next_power_of_two();
            self.batch = SnapshotBatch::new(self.capacity, self.indicator_count);
        }
        let (producer, batch, events) = (&mut self.producer, &mut self.batch, moment.iter());
        // The hub never mixes kinds, so the other arms cannot be reached.
        match first.body {
            Body::Open { .. } => producer.fill_opens(batch, first.time_ns, events.map(|event| match event.body {
                Body::Open { price } => (event.instrument, event::decimal(price)),
                _ => unreachable!("Mixed live events"),
            }))?,
            Body::Candle { .. } => {
                // Candles of different lengths can end together.
                if moment.iter().any(|event| event.start_ns != first.start_ns) { return Err(EventError::TimestampMismatch.into()); }
                producer.fill_candles(batch, first.start_ns, first.time_ns, events.map(|event| match event.body {
                    Body::Candle { open, high, low, close, volume } => (event.instrument, event::bar(event.time_ns, [open, high, low, close], volume)),
                    _ => unreachable!("Mixed live events"),
                }))?
            }
            Body::Trade { .. } => producer.fill_trades(batch, first.time_ns, events.map(|event| match event.body {
                Body::Trade { price, quantity, aggressor } => (event.instrument, event::trade(event.time_ns, price, quantity), true, aggressor),
                _ => unreachable!("Mixed live events"),
            }))?,
            Body::Gap => {
                if self.on_gap == OnGap::Stop {
                    return Err(LiveError::Gap { instrument: first.instrument, start_ns: first.start_ns, end_ns: first.time_ns });
                }
                self.gaps_passed += moment.len() as u64;
                return Ok(());
            }
        }
        Ok(self.engine.process_with_simulator(&mut self.batch, &mut self.simulator)?)
    }
}
