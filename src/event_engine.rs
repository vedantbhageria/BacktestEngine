//! Shared chronological event-processing interfaces for historical and live bars.

use crate::history::{Bar, BarHistory};
use crate::indicator_plan::{IndicatorPlan, IndicatorValue, InstrumentIndicators};
use crate::look_back::{LookBack, PastSnapshot};
use crate::market::{MarketRegistry, MarketState, Quote, Trade};
use crate::order::{ExecutionReport, Fill, OrderActions, OrderCommand, OrderEngine, OrderError, OrderId, OrderRecord, OrderRequest, OrderUpdate, RejectionReason, ReportKind, Side};
use crate::execution::{DepthLevel, ExecutionError, ExecutionSimulator};
use crate::margin::PortfolioError;
use crate::portfolio::{CashCheckConfig, CashDecision, PortfolioConfig, PortfolioEngine};
use crate::risk::{RiskEngine, RiskLimits, RiskStops};

pub use crate::market::{InstrumentId, MarketId};
pub const DEFAULT_EVENT_QUEUE_CAPACITY: usize = 64;
pub const DEFAULT_TIMESTAMPS_PER_BLOCK: usize = 64;
pub const DEFAULT_EVENT_BLOCK_CAPACITY: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventError {
    EmptyBatch,
    BatchCapacity,
    IndicatorLayout,
    UnknownInstrument,
    TimestampMismatch,
    OutOfOrder,
    Portfolio(PortfolioError),
}

impl std::fmt::Display for EventError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}

impl std::error::Error for EventError {}
impl From<PortfolioError> for EventError { fn from(error: PortfolioError) -> Self { Self::Portfolio(error) } }

#[derive(Debug, Clone, Copy)]
struct MarketBar {
    instrument: InstrumentId,
    bar: Bar,
    kind: ObservationKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationKind {
    CandleOpen,
    Candle { start_ns: i64 },
    Trade { quantity_known: bool, aggressor: Option<Side> },
}

impl MarketBar {
    fn trade(&self) -> Trade {
        Trade { timestamp_ns: self.bar.timestamp_ns, price: self.bar.close, quantity: self.bar.volume }
    }
}

pub struct EnrichedBar<'a> {
    pub instrument: InstrumentId,
    pub bar: &'a Bar,
    pub indicators: &'a [IndicatorValue],
    pub kind: ObservationKind,
}

/// The producer owns indicator histories. It publishes ready, timestamp-ordered
/// batches and continues to the next timestamp without touching portfolio state.
pub struct IndicatorProducer {
    states: Vec<Vec<InstrumentIndicators>>,
    indicator_count: usize,
    last_timestamp: Option<i64>,
}

impl IndicatorProducer {
    pub fn new(plan: &IndicatorPlan, registry: &MarketRegistry) -> Self {
        Self { states: registry.markets().iter().map(|market| (0..market.len()).map(|_| plan.instantiate()).collect()).collect(),
               indicator_count: plan.requests().len(), last_timestamp: None }
    }

    /// Input is a chronological timestamp bucket. Validation is performed
    /// before state changes, so a failed fill can be corrected and retried.
    pub fn fill<I>(&mut self, batch: &mut SnapshotBatch, timestamp_ns: i64, input: I) -> Result<(), EventError>
    where I: ExactSizeIterator<Item = (InstrumentId, Bar)> + Clone
    {
        self.fill_candles(batch, timestamp_ns, timestamp_ns, input)
    }

    pub fn fill_candles<I>(&mut self, batch: &mut SnapshotBatch, start_ns: i64, timestamp_ns: i64, input: I) -> Result<(), EventError>
    where I: ExactSizeIterator<Item = (InstrumentId, Bar)> + Clone
    {
        if start_ns > timestamp_ns { return Err(EventError::TimestampMismatch); }
        self.fill_observations(batch, timestamp_ns, input.map(|(instrument, bar)| MarketBar { instrument, bar, kind: ObservationKind::Candle { start_ns } }))
    }

    /// Opening prices travel through the same FIFO as the completed candles.
    /// They do not advance indicator histories or publish future OHLCV values.
    pub fn fill_opens<I>(&mut self, batch: &mut SnapshotBatch, timestamp_ns: i64, input: I) -> Result<(), EventError>
    where I: ExactSizeIterator<Item = (InstrumentId, f64)> + Clone
    {
        self.fill_observations(batch, timestamp_ns, input.map(|(instrument, price)| MarketBar {
            instrument, bar: Bar { timestamp_ns, open: price, high: price, low: price, close: price, volume: 0.0 },
            kind: ObservationKind::CandleOpen,
        }))
    }

    /// A trade is one observation of the indicators. Its synthetic OHLC fields
    /// describe that price observation only; market candles remain independent.
    pub fn fill_trades<I>(&mut self, batch: &mut SnapshotBatch, timestamp_ns: i64, input: I) -> Result<(), EventError>
    where I: ExactSizeIterator<Item = (InstrumentId, Trade, bool, Option<Side>)> + Clone
    {
        self.fill_observations(batch, timestamp_ns, input.map(|(instrument, trade, quantity_known, aggressor)| MarketBar {
            instrument,
            bar: Bar { timestamp_ns: trade.timestamp_ns, open: trade.price, high: trade.price, low: trade.price,
                       close: trade.price, volume: if quantity_known { trade.quantity } else { 0.0 } },
            kind: ObservationKind::Trade { quantity_known, aggressor },
        }))
    }

    fn fill_observations<I>(&mut self, batch: &mut SnapshotBatch, timestamp_ns: i64, input: I) -> Result<(), EventError>
    where I: ExactSizeIterator<Item = MarketBar> + Clone
    {
        self.validate(batch.snapshots.len(), batch.indicator_count, timestamp_ns, input.clone())?;
        batch.timestamp_ns = timestamp_ns;
        batch.events.clear();
        for (slot, event) in input.enumerate() {
            if event.kind != ObservationKind::CandleOpen {
                self.states[event.instrument.market as usize][event.instrument.slot as usize].update_snapshot(event.bar, &mut batch.snapshots[slot]);
            }
            batch.events.push(event);
        }
        self.last_timestamp = Some(timestamp_ns);
        Ok(())
    }

    fn validate<I>(&self, max_events: usize, indicator_count: usize, timestamp_ns: i64, input: I) -> Result<(), EventError>
    where I: ExactSizeIterator<Item = MarketBar>
    {
        if input.len() == 0 { return Err(EventError::EmptyBatch); }
        if input.len() > max_events { return Err(EventError::BatchCapacity); }
        if indicator_count != self.indicator_count { return Err(EventError::IndicatorLayout); }
        if self.last_timestamp.is_some_and(|last| timestamp_ns < last) { return Err(EventError::OutOfOrder); }
        for event in input {
            let id = event.instrument;
            if self.states.get(id.market as usize).is_none_or(|market| id.slot as usize >= market.len()) {
                return Err(EventError::UnknownInstrument);
            }
            if event.bar.timestamp_ns != timestamp_ns { return Err(EventError::TimestampMismatch); }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineStats {
    pub batches: u64,
    pub events: u64,
    pub opening_batches: u64,
    pub opening_events: u64,
    pub timestamp_ns: Option<i64>,
}

/// Fixed pool of owned indicator buffers. Each event holds a vector handle;
/// moving that handle between the queue and the consumer moves no values.
pub struct SnapshotBatch {
    timestamp_ns: i64,
    events: Vec<MarketBar>,
    snapshots: Vec<Vec<IndicatorValue>>,
    indicator_count: usize,
}

impl SnapshotBatch {
    pub fn new(max_events: usize, indicator_count: usize) -> Self {
        Self {
            timestamp_ns: 0,
            events: Vec::with_capacity(max_events),
            snapshots: (0..max_events).map(|_| vec![IndicatorValue::Unavailable; indicator_count]).collect(),
            indicator_count,
        }
    }

    pub fn allocated_payload_bytes(&self) -> usize {
        self.events.capacity() * std::mem::size_of::<MarketBar>()
            + self.snapshots.capacity() * std::mem::size_of::<Vec<IndicatorValue>>()
            + self.snapshots.iter().map(|values| values.capacity() * std::mem::size_of::<IndicatorValue>()).sum::<usize>()
    }
    fn is_opening(&self) -> bool {
        self.events.first().is_some_and(|event| event.kind == ObservationKind::CandleOpen)
    }
    fn is_candles(&self) -> bool {
        self.events.first().is_some_and(|event| matches!(event.kind, ObservationKind::Candle { .. }))
    }
}

/// The default producer/consumer channel holds 64 preallocated timestamp batches.
pub fn event_channel(max_events: usize, indicator_count: usize)
    -> (crate::spsc::Producer<SnapshotBatch>, crate::spsc::Consumer<SnapshotBatch>)
{
    crate::spsc::channel(DEFAULT_EVENT_QUEUE_CAPACITY, || SnapshotBatch::new(max_events, indicator_count))
        .expect("Default event queue capacity is a power of two")
}

/// A FIFO slot containing several chronological timestamp batches. The batch
/// descriptors and indicator buffers are allocated once and reused. A block
/// may be published partially filled, including for immediate live delivery.
pub struct SnapshotBlock {
    batches: Box<[SnapshotBatch]>,
    len: usize,
}

impl SnapshotBlock {
    pub fn new(timestamps: usize, max_events: usize, indicator_count: usize) -> Self {
        assert!(timestamps > 0, "A snapshot block needs at least one timestamp slot");
        Self {
            batches: (0..timestamps).map(|_| SnapshotBatch::new(max_events, indicator_count)).collect(),
            len: 0,
        }
    }

    /// Reuse a locally consumed block without reallocating timestamp slots.
    /// Each subsequent append clears the slot's old events before filling it.
    pub fn clear(&mut self) { self.len = 0 }

    pub fn capacity(&self) -> usize { self.batches.len() }
    pub fn len(&self) -> usize { self.len }
    pub fn is_empty(&self) -> bool { self.len == 0 }
    pub fn is_full(&self) -> bool { self.len == self.capacity() }

    /// A successful append fills exactly one timestamp using the existing
    /// producer. Failed fills leave the previous completed prefix available.
    pub fn append(&mut self, fill: impl FnOnce(&mut SnapshotBatch) -> Result<(), EventError>) -> Result<(), EventError> {
        let batch = self.batches.get_mut(self.len).ok_or(EventError::BatchCapacity)?;
        batch.events.clear();
        fill(batch)?;
        if batch.events.is_empty() { return Err(EventError::EmptyBatch); }
        self.len += 1;
        Ok(())
    }

    pub fn allocated_payload_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.batches.len() * std::mem::size_of::<SnapshotBatch>()
            + self.batches.iter().map(SnapshotBatch::allocated_payload_bytes).sum::<usize>()
    }

    fn batches_mut(&mut self) -> &mut [SnapshotBatch] { &mut self.batches[..self.len] }
}

pub struct SnapshotBlockProducer {
    queue: crate::spsc::Producer<SnapshotBlock>,
}

impl SnapshotBlockProducer {
    /// Publish the completed prefix even if a subsequent append fails, because
    /// the producer's indicator histories have already advanced for that prefix.
    /// An empty block is never published.
    #[inline]
    pub fn publish(&mut self, fill: impl FnOnce(&mut SnapshotBlock) -> Result<(), EventError>)
        -> Result<usize, crate::spsc::PublishError<EventError>>
    {
        let (count, result) = self.queue.publish(|block| {
            block.clear();
            let result = fill(block);
            if block.is_empty() {
                return Err(result.err().unwrap_or(EventError::EmptyBatch));
            }
            Ok((block.len(), result))
        })?;
        result.map_err(crate::spsc::PublishError::Fill)?;
        Ok(count)
    }
}

/// The caller chooses the number of queue slots and timestamps per slot.
/// Queue capacity is measured in blocks, not individual timestamps.
pub fn event_block_channel(blocks: usize, timestamps_per_block: usize, max_events_per_timestamp: usize, indicator_count: usize)
    -> Result<(SnapshotBlockProducer, crate::spsc::Consumer<SnapshotBlock>), crate::spsc::InvalidCapacity>
{
    event_block_channel_with_wait(blocks, timestamps_per_block, max_events_per_timestamp, indicator_count, crate::spsc::DEFAULT_WAIT_POLICY)
}

pub fn event_block_channel_with_wait(blocks: usize, timestamps_per_block: usize, max_events_per_timestamp: usize, indicator_count: usize,
                                     policy: crate::spsc::WaitPolicy)
    -> Result<(SnapshotBlockProducer, crate::spsc::Consumer<SnapshotBlock>), crate::spsc::InvalidCapacity>
{
    if timestamps_per_block == 0 || max_events_per_timestamp == 0 { return Err(crate::spsc::InvalidCapacity); }
    let (queue, consumer) = crate::spsc::channel_with_wait(blocks, policy, || SnapshotBlock::new(timestamps_per_block, max_events_per_timestamp, indicator_count))?;
    Ok((SnapshotBlockProducer { queue }, consumer))
}

/// Historical replay defaults to 64 timestamps per block and eight reusable
/// blocks (512 buffered timestamps). Live producers can publish partial blocks.
pub fn default_event_block_channel(max_events_per_timestamp: usize, indicator_count: usize)
    -> Result<(SnapshotBlockProducer, crate::spsc::Consumer<SnapshotBlock>), crate::spsc::InvalidCapacity>
{
    event_block_channel(DEFAULT_EVENT_BLOCK_CAPACITY, DEFAULT_TIMESTAMPS_PER_BLOCK, max_events_per_timestamp, indicator_count)
}

/// Immutable consumer view of the current timestamp. All current batch events
/// remain visible, including repeated observations of the same instrument.
pub struct SnapshotView<'a> {
    markets: &'a [MarketState],
    batch: &'a SnapshotBatch,
    portfolio: Option<&'a PortfolioEngine>,
    look_back: Option<&'a LookBack>,
}

impl SnapshotView<'_> {
    pub fn timestamp_ns(&self) -> i64 { self.batch.timestamp_ns }
    pub fn markets(&self) -> &[MarketState] { self.markets }
    pub fn portfolio(&self) -> Option<&PortfolioEngine> { self.portfolio }
    pub fn market(&self, market: MarketId) -> Option<&MarketState> { self.markets.get(market as usize) }

    #[inline]
    pub fn bar(&self, instrument: InstrumentId) -> Option<Bar> {
        self.market(instrument.market)?.bars().bar(instrument.slot)
    }

    #[inline]
    pub fn close(&self, instrument: InstrumentId) -> Option<f64> {
        self.market(instrument.market)?.bars().close(instrument.slot)
    }

    pub fn iter(&self) -> impl Iterator<Item = EnrichedBar<'_>> {
        self.batch.events.iter().zip(&self.batch.snapshots).map(|(event, values)| {
            EnrichedBar { instrument: event.instrument, bar: &event.bar, indicators: values, kind: event.kind }
        })
    }

    /// The snapshot `ago` observations before the instrument's newest one.
    /// 0 is the newest. An instrument absent from this timestamp keeps its
    /// own count. `None` before that much data has been seen, or beyond the
    /// strategy's `look_back`.
    pub fn past(&self, instrument: InstrumentId, ago: usize) -> Option<PastSnapshot<'_>> {
        self.look_back?.past(instrument, ago)
    }

    /// Price columns up to and including the newest observation, oldest first.
    /// `None` unless the strategy asked for a `look_back`.
    pub fn history(&self, instrument: InstrumentId) -> Option<&BarHistory> {
        self.look_back?.bars(instrument)
    }

    /// The most recent consumed indicator snapshot, including this batch.
    /// Instruments absent from this timestamp retain their preceding snapshot.
    pub fn latest_indicators(&self, instrument: InstrumentId) -> Option<&[IndicatorValue]> {
        let market = self.market(instrument.market)?;
        if !market.has_indicator_data(instrument.slot) { return None; }
        let index = instrument.slot as usize;
        let slot = market.active[index];
        Some(if slot == usize::MAX { &market.latest[index] } else { &self.batch.snapshots[slot] })
    }
}

/// Strategy callbacks observe the complete current market snapshot.
pub trait Strategy {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>);

    /// How many observations before the newest one `SnapshotView::past` can
    /// reach, for each instrument. Read once, when the engine is created.
    /// Memory for all of them is reserved then. 0 keeps no history.
    fn look_back(&self) -> usize { 0 }

    fn on_order_update(&mut self, _update: &OrderUpdate, _orders: &mut OrderActions<'_>) {}
    fn on_quote(&mut self, _instrument: InstrumentId, _quote: Quote, _orders: &mut OrderActions<'_>) {}
}

pub struct CentralEventEngine<S> {
    markets: Vec<MarketState>,
    stats: EngineStats,
    strategy: S,
    indicator_count: usize,
    orders: OrderEngine,
    portfolio: Option<PortfolioEngine>,
    risk: Option<RiskEngine>,
    look_back: Option<LookBack>,
}

impl<S: Strategy> CentralEventEngine<S> {
    pub fn new(registry: &MarketRegistry, indicator_count: usize, strategy: S) -> Self {
        Self {
            markets: registry.markets().iter().map(|definition| MarketState::new(definition.clone(), indicator_count)).collect(),
            stats: EngineStats::default(),
            look_back: LookBack::new(registry, strategy.look_back(), indicator_count),
            strategy,
            indicator_count,
            orders: OrderEngine::new(registry),
            portfolio: None,
            risk: None,
        }
    }

    pub fn with_portfolio(registry: &MarketRegistry, indicator_count: usize, strategy: S, config: PortfolioConfig)
        -> Result<Self, PortfolioError>
    {
        Self::with_portfolio_and_cash_checks(registry, indicator_count, strategy, config, CashCheckConfig::default())
    }

    pub fn with_portfolio_and_cash_checks(registry: &MarketRegistry, indicator_count: usize, strategy: S, config: PortfolioConfig, cash_checks: CashCheckConfig)
        -> Result<Self, PortfolioError>
    {
        let mut engine = Self::new(registry, indicator_count, strategy);
        engine.portfolio = Some(PortfolioEngine::with_cash_checks(registry, config, cash_checks)?);
        Ok(engine)
    }

    pub fn stats(&self) -> EngineStats { self.stats }
    pub fn strategy(&self) -> &S { &self.strategy }
    pub fn into_strategy(self) -> S { self.strategy }
    pub fn markets(&self) -> &[MarketState] { &self.markets }
    pub fn market(&self, market: MarketId) -> Option<&MarketState> { self.markets.get(market as usize) }
    /// Opt into active-only slices and disk-backed historical lookup before replay.
    pub fn enable_compact_orders(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.orders.enable_compact(path)?;
        if let Some(p) = &mut self.portfolio { p.compact_reservations(); }
        Ok(())
    }
    /// Compact replay with a bounded background writer and the same lookup semantics.
    pub fn enable_async_compact_orders(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.orders.enable_async_compact(path)?;
        if let Some(p) = &mut self.portfolio { p.compact_reservations(); }
        Ok(())
    }
    /// Opt into generational slots for active orders and reservations plus async archival.
    pub fn enable_slot_orders(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.orders.enable_slot_orders(path)?;
        if let Some(p) = &mut self.portfolio { p.slot_reservations(); }
        Ok(())
    }
    /// Flush before accepting a compact replay result to surface deferred I/O errors.
    pub fn flush_order_archive(&self) -> Result<(), OrderError> { self.orders.flush_archive() }
    pub fn lookup_order(&self, id: OrderId) -> Result<OrderRecord, OrderError> { self.orders.lookup(id) }
    /// Total submitted and rejected, including archived records.
    pub fn order_counts(&self) -> (usize, usize) { self.orders.counts() }
    /// Compact mode returns active orders only, in unspecified order.
    pub fn orders(&self) -> &[OrderRecord] { self.orders.orders() }
    pub fn portfolio(&self) -> Option<&PortfolioEngine> { self.portfolio.as_ref() }
    /// One entry for each account, in the same order. An empty list turns all limits off.
    pub fn set_risk_limits(&mut self, limits: &[RiskLimits]) -> Result<(), PortfolioError> {
        self.risk = RiskEngine::new(limits, self.portfolio.as_ref())?;
        Ok(())
    }
    pub fn risk_stops(&self) -> RiskStops { self.risk.as_ref().map(|risk| risk.stops).unwrap_or_default() }
    pub fn reserve_orders(&mut self, orders: usize, commands: usize) {
        self.orders.reserve(orders, commands);
        if let Some(portfolio) = &mut self.portfolio { portfolio.reserve_order_capacity(orders); }
    }
    pub fn drain_order_commands(&mut self) -> Result<Vec<OrderCommand>, OrderError> {
        let mut commands = Vec::new();
        while let Some(command) = self.next_order_command()? { commands.push(command); }
        Ok(commands)
    }

    /// Every order leaves the engine here, for the simulated provider and for
    /// externally consumed commands alike, and only once it has been approved.
    pub fn next_order_command(&mut self) -> Result<Option<OrderCommand>, OrderError> {
        while let Some(command) = self.orders.next_command() {
            match command {
                OrderCommand::Submit { order_id, timestamp_ns, request } => {
                    let now = self.stats.timestamp_ns.unwrap_or(timestamp_ns).max(timestamp_ns);
                    if let Some(reason) = self.rejection(order_id, request, now)? {
                        self.process_simulated_order_update(order_id, now, ReportKind::Rejected(reason))?;
                        continue;
                    }
                }
                OrderCommand::Cancel { order_id, .. } if self.orders.lookup(order_id)?.status.is_terminal() => continue,
                _ => {}
            }
            return Ok(Some(command));
        }
        Ok(None)
    }

    /// The risk limits come first, then the cash check, which also sets the
    /// cash aside. A rejected order changes neither cash nor positions.
    fn rejection(&mut self, order: OrderId, request: OrderRequest, now: i64) -> Result<Option<RejectionReason>, OrderError> {
        let quote = self.market(request.instrument.market).and_then(|market| market.quotes().quote(request.instrument.slot));
        let Some(portfolio) = &mut self.portfolio else { return Ok(None); };
        if let Some(risk) = &mut self.risk && let Some(reason) = risk.check(request, portfolio)? { return Ok(Some(reason)); }
        let Err(error) = portfolio.reserve_with_quote(order, request, quote, now) else { return Ok(None); };
        Ok(Some(match error {
            PortfolioError::InsufficientMargin => RejectionReason::InsufficientMargin,
            PortfolioError::InsufficientCash => RejectionReason::InsufficientCash,
            PortfolioError::InsufficientPosition | PortfolioError::MissingMark => RejectionReason::Risk,
            PortfolioError::InvalidQuantity | PortfolioError::InvalidPrice | PortfolioError::ArithmeticOverflow => RejectionReason::Invalid,
            _ => return Err(error.into()),
        }))
    }

    pub fn process_simulated_order_update(&mut self, order: OrderId, timestamp_ns: i64, kind: ReportKind)
        -> Result<Option<OrderUpdate>, OrderError>
    {
        let report = self.orders.simulated_report(order, timestamp_ns, kind)?;
        self.process_order_report(report)
    }

    /// Simulated and externally observed live execution reports use this same
    /// entry point and advance the central clock once, in event order.
    pub fn process_order_report(&mut self, report: ExecutionReport) -> Result<Option<OrderUpdate>, OrderError> {
        let update = self.orders.preview_at(report, self.stats.timestamp_ns)?;
        if let Some(update) = update {
            self.orders.stage_update(&update)?;
            if let Some(portfolio) = &mut self.portfolio { portfolio.apply_update(&update)?; }
            self.orders.commit_update(update);
            self.stats.timestamp_ns = Some(report.timestamp_ns);
            self.strategy.on_order_update(&update, &mut OrderActions::new(&mut self.orders, report.timestamp_ns, self.portfolio.as_ref()));
        }
        Ok(update)
    }
    pub fn latest_indicators(&self, instrument: InstrumentId) -> Option<&[IndicatorValue]> {
        let market = self.market(instrument.market)?;
        if !market.has_indicator_data(instrument.slot) { return None; }
        Some(&market.latest[instrument.slot as usize])
    }

    pub fn allocated_snapshot_bytes(&self) -> usize {
        self.markets.iter().map(MarketState::snapshot_bytes).sum()
    }

    pub fn process(&mut self, batch: &mut SnapshotBatch) -> Result<(), EventError> {
        self.validate_batch(batch)?;
        self.mark_batch(batch)?;
        self.install_batch(batch);
        self.dispatch_snapshot(batch);
        Ok(())
    }

    /// Each timestamp retains a separate market, strategy and order callback.
    /// Releasing the outer FIFO slot only occurs after this entire prefix.
    pub fn process_block(&mut self, block: &mut SnapshotBlock) -> Result<(), EventError> {
        if block.is_empty() { return Err(EventError::EmptyBatch); }
        for batch in block.batches_mut() { self.process(batch)?; }
        Ok(())
    }

    fn validate_batch(&self, batch: &SnapshotBatch) -> Result<(), EventError> {
        if batch.indicator_count != self.indicator_count { return Err(EventError::IndicatorLayout); }
        if batch.events.is_empty() { return Err(EventError::EmptyBatch); }
        if self.stats.timestamp_ns.is_some_and(|last| batch.timestamp_ns < last) { return Err(EventError::OutOfOrder); }
        if batch.events.iter().any(|event| {
            self.markets.get(event.instrument.market as usize).is_none_or(|market| event.instrument.slot as usize >= market.len())
        }) { return Err(EventError::UnknownInstrument); }
        Ok(())
    }

    fn install_batch(&mut self, batch: &SnapshotBatch) {
        for (slot, event) in batch.events.iter().enumerate() {
            let market = &mut self.markets[event.instrument.market as usize];
            match event.kind {
                ObservationKind::CandleOpen => {
                    market.install_open(event.instrument.slot, batch.timestamp_ns, event.bar.open);
                    continue;
                }
                ObservationKind::Candle { .. } => market.install_bar(event.instrument.slot, event.bar),
                ObservationKind::Trade { .. } => market.update_trade(event.instrument.slot, event.trade()).expect("Validated chronological trade"),
            }
            market.active[event.instrument.slot as usize] = slot;
        }
        self.stats.timestamp_ns = Some(batch.timestamp_ns);
        self.stats.batches += 1;
        self.stats.events += batch.events.len() as u64;
        if batch.is_opening() {
            self.stats.opening_batches += 1;
            self.stats.opening_events += batch.events.len() as u64;
        }
    }

    fn mark_batch(&mut self, batch: &SnapshotBatch) -> Result<(), EventError> {
        if let Some(portfolio) = &mut self.portfolio {
            if let Some(risk) = &mut self.risk { risk.before_event(batch.timestamp_ns, portfolio)?; }
            for event in &batch.events { portfolio.mark(event.instrument, event.bar.close)?; }
        }
        Ok(())
    }

    fn mark_quote(&mut self, instrument: InstrumentId, quote: Quote) -> Result<(), EventError> {
        if let Some(portfolio) = &mut self.portfolio {
            if let Some(risk) = &mut self.risk { risk.before_event(quote.timestamp_ns, portfolio)?; }
            portfolio.mark(instrument, quote.bid + (quote.ask - quote.bid) * 0.5)?;
        }
        Ok(())
    }

    fn dispatch_snapshot(&mut self, batch: &mut SnapshotBatch) {
        if batch.is_opening() { return; }
        // Recorded here, not by the producer, which is already further ahead.
        if let Some(look_back) = &mut self.look_back {
            for (event, values) in batch.events.iter().zip(&batch.snapshots) {
                if event.kind != ObservationKind::CandleOpen { look_back.push(event.instrument, event.bar, values); }
            }
        }
        self.strategy.on_snapshot(&SnapshotView {
            markets: &self.markets, batch, portfolio: self.portfolio.as_ref(), look_back: self.look_back.as_ref(),
        }, &mut OrderActions::new(&mut self.orders, batch.timestamp_ns, self.portfolio.as_ref()));
        // The final observation for each instrument becomes its persistent
        // snapshot. Its predecessor returns to the queue for the producer.
        for (slot, event) in batch.events.iter().enumerate() {
            let market = &mut self.markets[event.instrument.market as usize];
            let index = event.instrument.slot as usize;
            if market.active[index] == slot {
                std::mem::swap(&mut market.latest[index], &mut batch.snapshots[slot]);
                market.active[index] = usize::MAX;
            }
        }
    }

    /// Prior orders interact with each current observation before the strategy
    /// sees the completed batch. New strategy orders become working afterward,
    /// and wait for the next observation unless candles fill at the same close.
    pub fn process_with_simulator(&mut self, batch: &mut SnapshotBatch, simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        self.validate_batch(batch)?;
        let sent_before = self.orders.counts().0;
        for event in &batch.events {
            match event.kind {
                ObservationKind::CandleOpen => simulator.validate_open(event.instrument, batch.timestamp_ns, event.bar.open)?,
                ObservationKind::Candle { start_ns } => simulator.validate_candle(event.instrument, start_ns, event.bar)?,
                ObservationKind::Trade { quantity_known, .. } => simulator.validate_trade(event.instrument, event.trade(), quantity_known)?,
            }
        }
        self.mark_batch(batch)?;
        self.install_batch(batch);
        for event in &batch.events {
            match event.kind {
                ObservationKind::CandleOpen => simulator.open(event.instrument, batch.timestamp_ns, event.bar.open,
                    &mut |order, fill, timestamp| self.execute_simulated_fill(order, fill, timestamp))?,
                ObservationKind::Candle { start_ns } => simulator.candle(event.instrument, start_ns, event.bar,
                    &mut |order, fill, timestamp| self.execute_simulated_fill(order, fill, timestamp))?,
                ObservationKind::Trade { quantity_known, aggressor } => simulator.trade(event.instrument, event.trade(), quantity_known, aggressor,
                    &mut |order, fill, timestamp| self.execute_simulated_fill(order, fill, timestamp))?,
            }
            self.apply_simulator_reports(simulator)?;
        }
        self.dispatch_snapshot(batch);
        self.dispatch_simulator_commands(simulator)?;
        if simulator.fills_new_orders() && batch.is_candles() { self.fill_new_orders(sent_before, batch.timestamp_ns, simulator)?; }
        Ok(())
    }

    /// Orders sent in answer to these fills wait for the next candle, so one
    /// candle can never go round in circles.
    fn fill_new_orders(&mut self, sent_before: usize, timestamp_ns: i64, simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        for id in self.orders.sent_after(sent_before) {
            let Some(instrument) = self.orders.order(id).map(|order| order.request.instrument) else { continue; };
            // An instrument without a candle ending now has no new close yet.
            let bar = self.markets[instrument.market as usize].bars().bar(instrument.slot);
            let Some(bar) = bar.filter(|bar| bar.timestamp_ns == timestamp_ns) else { continue; };
            simulator.new_order(instrument, id, bar, &mut |order, fill, timestamp| self.execute_simulated_fill(order, fill, timestamp))?;
            self.apply_simulator_reports(simulator)?;
        }
        self.dispatch_simulator_commands(simulator)
    }

    pub fn process_block_with_simulator(&mut self, block: &mut SnapshotBlock, simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        if block.is_empty() { return Err(EventError::EmptyBatch.into()); }
        for batch in block.batches_mut() { self.process_with_simulator(batch, simulator)?; }
        Ok(())
    }

    pub fn process_quote_with_simulator(&mut self, instrument: InstrumentId, quote: Quote, simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        self.validate_market_event(instrument, quote.timestamp_ns)?;
        simulator.validate_quote(instrument, quote)?;
        self.mark_quote(instrument, quote)?;
        self.markets[instrument.market as usize].update_quote(instrument.slot, quote)?;
        self.stats.timestamp_ns = Some(quote.timestamp_ns);
        self.stats.events += 1;
        simulator.quote(instrument, quote, &mut |order, fill, timestamp| self.execute_simulated_fill(order, fill, timestamp))?;
        self.apply_simulator_reports(simulator)?;
        self.strategy.on_quote(instrument, quote, &mut OrderActions::new(&mut self.orders, quote.timestamp_ns, self.portfolio.as_ref()));
        self.dispatch_simulator_commands(simulator)
    }

    pub fn process_depth_with_simulator(&mut self, instrument: InstrumentId, timestamp_ns: i64, bids: &[DepthLevel], asks: &[DepthLevel], simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        self.validate_market_event(instrument, timestamp_ns)?;
        simulator.validate_depth(instrument, bids, asks)?;
        let top = bids.first().zip(asks.first()).map(|(bid, ask)| Quote {
            timestamp_ns, bid: bid.price, ask: ask.price, bid_size: bid.quantity, ask_size: ask.quantity,
        });
        if let Some(quote) = top {
            self.mark_quote(instrument, quote)?;
            self.markets[instrument.market as usize].update_quote(instrument.slot, quote)?;
        } else {
            self.markets[instrument.market as usize].clear_quote(instrument.slot);
        }
        self.stats.timestamp_ns = Some(timestamp_ns);
        self.stats.events += 1;
        simulator.depth(instrument, timestamp_ns, bids, asks, &mut |order, fill, timestamp| self.execute_simulated_fill(order, fill, timestamp))?;
        self.apply_simulator_reports(simulator)?;
        if let Some(quote) = top {
            self.strategy.on_quote(instrument, quote, &mut OrderActions::new(&mut self.orders, timestamp_ns, self.portfolio.as_ref()));
        }
        self.dispatch_simulator_commands(simulator)
    }

    fn validate_market_event(&self, instrument: InstrumentId, timestamp_ns: i64) -> Result<(), EventError> {
        if self.stats.timestamp_ns.is_some_and(|last| timestamp_ns < last) { return Err(EventError::OutOfOrder); }
        if self.markets.get(instrument.market as usize).is_none_or(|market| instrument.slot as usize >= market.len()) { return Err(EventError::UnknownInstrument); }
        Ok(())
    }

    fn apply_simulator_reports(&mut self, simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        while let Some(report) = simulator.next_report() {
            self.process_simulated_order_update(report.order, report.timestamp_ns, report.kind)?;
        }
        Ok(())
    }

    /// Affordability is checked immediately against the current portfolio.
    /// The approved fill and any cash cancellation commit before the simulator
    /// consumes liquidity or considers the next competing order.
    #[inline]
    fn execute_simulated_fill(&mut self, order: OrderId, fill: Fill, timestamp_ns: i64) -> Result<CashDecision, ExecutionError> {
        let decision = if let Some(portfolio) = &self.portfolio {
            portfolio.affordable_fill(order, fill.price_ticks, fill.quantity_lots).map_err(OrderError::from)?
        } else { CashDecision { lots: fill.quantity_lots, cancel_remainder: false } };
        if decision.lots > 0 {
            self.process_simulated_order_update(order, timestamp_ns, ReportKind::Fill(Fill { quantity_lots: decision.lots, ..fill }))?;
        }
        if decision.cancel_remainder {
            self.process_simulated_order_update(order, timestamp_ns, ReportKind::CancelledForCash)?;
        }
        Ok(decision)
    }

    fn dispatch_simulator_commands(&mut self, simulator: &mut ExecutionSimulator) -> Result<(), ExecutionError> {
        while let Some(command) = self.next_order_command()? {
            let id = match command { OrderCommand::Submit { order_id, .. } | OrderCommand::Cancel { order_id, .. } => order_id };
            let order = *self.orders.order(id).ok_or(OrderError::UnknownOrder)?;
            if let OrderCommand::Submit { timestamp_ns, request, .. } = command {
                if let Some(risk) = self.portfolio.as_ref().and_then(|portfolio| portfolio.instrument(request.instrument)) {
                    if simulator.units(request.instrument)?.price_tick != risk.price_tick {
                        self.process_simulated_order_update(id, timestamp_ns, ReportKind::Rejected(RejectionReason::Invalid))?;
                        continue;
                    }
                }
            }
            simulator.handle_command(command, order)?;
            self.apply_simulator_reports(simulator)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::indicator_plan::{IndicatorRequest, IndicatorSpec, IndicatorUsage};
    use crate::market::MarketDefinition;
    use crate::spsc;
    use std::num::NonZeroUsize;

    fn bar(timestamp_ns: i64, close: f64) -> Bar {
        Bar { timestamp_ns, open: close, high: close, low: close, close, volume: 1.0 }
    }

    fn id(slot: u32) -> InstrumentId { InstrumentId::new(0, slot) }

    fn registry(instruments: usize) -> MarketRegistry {
        MarketRegistry::new(vec![
            MarketDefinition::new("Binance", (0..instruments).map(|i| format!("symbol_{i}")).collect()).unwrap(),
        ]).unwrap()
    }

    #[derive(Debug, Default, PartialEq)]
    struct Recorder(Vec<(i64, InstrumentId, f64)>);

    impl Strategy for Recorder {
        fn on_snapshot(&mut self, view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {
            for event in view.iter() {
                assert_eq!(view.bar(event.instrument), Some(*event.bar));
                self.0.push((view.timestamp_ns(), event.instrument, event.indicators[0].as_scalar().unwrap()));
            }
        }
    }

    fn plan() -> IndicatorPlan {
        IndicatorPlan::new(vec![IndicatorRequest {
            spec: IndicatorSpec::Ema(NonZeroUsize::new(3).unwrap()), usage: IndicatorUsage::Strategy,
        }]).unwrap()
    }

    #[test]
    fn threaded_and_direct_replay_have_identical_state_for_sparse_batches() {
        let plan = plan();
        let registry = registry(2);
        let events = [
            vec![(id(0), bar(1, 10.0)), (id(1), bar(1, 20.0))],
            vec![(id(1), bar(2, 22.0))],
            vec![(id(0), bar(3, 14.0)), (id(1), bar(3, 24.0))],
        ];
        let mut direct_producer = IndicatorProducer::new(&plan, &registry);
        let mut direct = CentralEventEngine::new(&registry, 1, Recorder::default());
        let mut reusable = SnapshotBatch::new(2, 1);
        for inputs in &events {
            direct_producer.fill(&mut reusable, inputs[0].1.timestamp_ns, inputs.iter().copied()).unwrap();
            direct.process(&mut reusable).unwrap();
        }

        let mut threaded_producer = IndicatorProducer::new(&plan, &registry);
        let mut threaded = CentralEventEngine::new(&registry, 1, Recorder::default());
        let (mut tx, mut rx) = spsc::channel(2, || SnapshotBatch::new(2, 1)).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                for inputs in &events {
                    tx.publish(|slot| threaded_producer.fill(slot, inputs[0].1.timestamp_ns, inputs.iter().copied())).unwrap();
                }
            });
            while let Some(result) = rx.receive_mut(|batch| threaded.process(batch)) { result.unwrap(); }
        });
        assert_eq!(direct.stats(), threaded.stats());
        assert_eq!(direct.market(0).unwrap().bars(), threaded.market(0).unwrap().bars());
        assert_eq!(direct.strategy(), threaded.strategy());
        for instrument in 0..2 {
            assert_eq!(direct.latest_indicators(id(instrument)), threaded.latest_indicators(id(instrument)));
        }
    }

    #[test]
    fn invalid_batch_is_rejected_before_indicator_state_advances() {
        let mut producer = IndicatorProducer::new(&plan(), &registry(2));
        let mut slot = SnapshotBatch::new(2, 1);
        let invalid = [(id(0), bar(1, 100.0)), (id(9), bar(1, 1.0))];
        assert_eq!(producer.fill(&mut slot, 1, invalid.into_iter()), Err(EventError::UnknownInstrument));
        producer.fill(&mut slot, 1, [(id(0), bar(1, 10.0))].into_iter()).unwrap();
        assert_eq!(slot.snapshots[0][0], IndicatorValue::Scalar(10.0));
    }

    #[test]
    fn timestamp_blocks_preserve_sparse_replay_across_wraps_and_partial_blocks() {
        let registry = registry(2);
        let plan = plan();
        let mut producer = IndicatorProducer::new(&plan, &registry);
        let mut direct_producer = IndicatorProducer::new(&plan, &registry);
        let mut direct = CentralEventEngine::new(&registry, 1, Recorder::default());
        let mut blocked = CentralEventEngine::new(&registry, 1, Recorder::default());
        let (mut tx, mut rx) = event_block_channel(2, 8, 1, 1).unwrap();
        let mut reusable = SnapshotBatch::new(1, 1);
        let timestamps = 35;
        for time in 0..timestamps {
            let observation = [(id((time % 2) as u32), bar(time, 10.0 + time as f64))];
            direct_producer.fill(&mut reusable, time, observation.into_iter()).unwrap();
            direct.process(&mut reusable).unwrap();
        }
        std::thread::scope(|scope| {
            scope.spawn(move || {
                for start in (0..timestamps).step_by(8) {
                    let published = tx.publish(|block| {
                        for time in start..(start + 8).min(timestamps) {
                            let observation = [(id((time % 2) as u32), bar(time, 10.0 + time as f64))];
                            block.append(|batch| producer.fill(batch, time, observation.into_iter()))?;
                        }
                        Ok(())
                    }).unwrap();
                    assert_eq!(published, (timestamps - start).min(8) as usize);
                }
            });
            let mut blocks = 0;
            while let Some(result) = rx.receive_mut(|block| blocked.process_block(block)) {
                result.unwrap();
                blocks += 1;
            }
            assert_eq!(blocks, 5);
        });
        assert_eq!(blocked.stats(), direct.stats());
        assert_eq!(blocked.strategy(), direct.strategy());
        assert_eq!(blocked.market(0).unwrap().bars(), direct.market(0).unwrap().bars());
        for instrument in 0..2 {
            assert_eq!(blocked.latest_indicators(id(instrument)), direct.latest_indicators(id(instrument)));
        }
    }

    #[test]
    fn block_failed_append_publishes_completed_prefix_and_permits_corrected_input() {
        let registry = registry(1);
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut engine = CentralEventEngine::new(&registry, 1, Recorder::default());
        let (mut tx, mut rx) = event_block_channel(2, 8, 1, 1).unwrap();
        let failure = tx.publish(|block| {
            block.append(|batch| producer.fill(batch, 1, [(id(0), bar(1, 10.0))].into_iter()))?;
            block.append(|batch| producer.fill(batch, 2, [(id(3), bar(2, 100.0))].into_iter()))?;
            Ok(())
        });
        assert_eq!(failure, Err(spsc::PublishError::Fill(EventError::UnknownInstrument)));
        assert_eq!(rx.receive_mut(|block| { assert_eq!(block.len(), 1); engine.process_block(block) }), Some(Ok(())));
        assert_eq!(engine.stats().batches, 1);
        assert_eq!(tx.publish(|_| Ok(())), Err(spsc::PublishError::Fill(EventError::EmptyBatch)));
        tx.publish(|block| block.append(|batch| producer.fill(batch, 2, [(id(0), bar(2, 12.0))].into_iter()))).unwrap();
        drop(tx);
        assert_eq!(rx.receive_mut(|block| engine.process_block(block)), Some(Ok(())));
        assert_eq!(rx.receive_mut(|block| engine.process_block(block)), None);
        assert_eq!(engine.stats().events, 2);
        assert_eq!(engine.latest_indicators(id(0)), Some(&[IndicatorValue::Scalar(11.0)][..]));
    }

    #[test]
    fn snapshots_retain_sparse_latest_values_and_recycle_allocations() {
        struct CheckSnapshots { seen: usize, retained: *const IndicatorValue }
        impl Strategy for CheckSnapshots {
            fn on_snapshot(&mut self, view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {
                let events = view.iter().collect::<Vec<_>>();
                match self.seen {
                    0 => {
                        self.retained = events[0].indicators.as_ptr();
                        assert_eq!(view.latest_indicators(id(0)).unwrap().as_ptr(), self.retained);
                        assert_eq!(view.latest_indicators(id(1)), None);
                    }
                    1 => {
                        assert_eq!(view.latest_indicators(id(0)).unwrap().as_ptr(), self.retained);
                        assert_eq!(view.latest_indicators(id(0)).unwrap()[0], IndicatorValue::Scalar(10.0));
                        assert_eq!(events.len(), 2);
                        assert_ne!(events[0].indicators, events[1].indicators);
                        assert_eq!(view.latest_indicators(id(1)), Some(events[1].indicators));
                    }
                    2 => {
                        assert_eq!(view.latest_indicators(id(1)).unwrap()[0], IndicatorValue::Scalar(22.0));
                        assert_eq!(view.latest_indicators(id(0)).unwrap()[0], IndicatorValue::Scalar(12.0));
                    }
                    _ => unreachable!(),
                }
                self.seen += 1;
            }
        }
        let plan = plan();
        let registry = registry(2);
        let mut producer = IndicatorProducer::new(&plan, &registry);
        let mut engine = CentralEventEngine::new(&registry, 1, CheckSnapshots { seen: 0, retained: std::ptr::null() });
        let (mut tx, mut rx) = spsc::channel(4, || SnapshotBatch::new(2, 1)).unwrap();
        // Prepublish all observations so that the producer is definitely ahead
        // when the consumer examines the first snapshot.
        tx.publish(|slot| producer.fill(slot, 1, [(id(0), bar(1, 10.0))].into_iter())).unwrap();
        tx.publish(|slot| producer.fill(slot, 2, [(id(1), bar(2, 20.0)), (id(1), bar(2, 24.0))].into_iter())).unwrap();
        tx.publish(|slot| producer.fill(slot, 3, [(id(0), bar(3, 14.0))].into_iter())).unwrap();
        drop(tx);
        while let Some(result) = rx.receive_mut(|batch| engine.process(batch)) { result.unwrap(); }
        assert_eq!(engine.stats().events, 4);
        assert_eq!(engine.strategy().seen, 3);
    }

    #[test]
    fn look_back_matches_what_the_strategy_saw_while_the_producer_is_ahead() {
        const LOOK_BACK: usize = 5;
        #[derive(Default)]
        struct Remembers { seen: [Vec<(Bar, Vec<IndicatorValue>)>; 2], calls: usize }
        impl Strategy for Remembers {
            fn look_back(&self) -> usize { LOOK_BACK }
            fn on_snapshot(&mut self, view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {
                self.calls += 1;
                for event in view.iter() {
                    self.seen[event.instrument.slot as usize].push((*event.bar, event.indicators.to_vec()));
                }
                for (slot, seen) in self.seen.iter().enumerate() {
                    let instrument = id(slot as u32);
                    for ago in 0..seen.len() + LOOK_BACK + 2 {
                        let expected = if ago <= LOOK_BACK { seen.iter().rev().nth(ago) } else { None };
                        let actual = view.past(instrument, ago);
                        assert_eq!(actual.map(|past| (past.bar, past.indicators.to_vec())), expected.cloned());
                        assert!(actual.is_none_or(|past| past.bar.timestamp_ns <= view.timestamp_ns()));
                    }
                    let closes = seen[seen.len().saturating_sub(LOOK_BACK + 1)..].iter().map(|(bar, _)| bar.close).collect::<Vec<_>>();
                    assert_eq!(view.history(instrument).unwrap().close(), closes);
                }
                assert!(view.past(id(9), 0).is_none() && view.history(id(9)).is_none());
                assert!(view.past(InstrumentId::new(3, 0), 0).is_none());
            }
        }
        let registry = registry(2);
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut engine = CentralEventEngine::new(&registry, 1, Remembers::default());
        let (mut tx, mut rx) = event_block_channel(16, 8, 3, 1).unwrap();
        // Everything is published before the first callback. The second
        // instrument is sparse and sometimes trades twice in one timestamp.
        for start in (0..96).step_by(8) {
            tx.publish(|block| {
                for time in start..start + 8 {
                    let price = 10.0 + time as f64;
                    let trade = |price| (id(1), Trade { timestamp_ns: time, price, quantity: 1.0 }, true, None);
                    block.append(|batch| match time % 4 {
                        0 => producer.fill_opens(batch, time, [(id(0), price)].into_iter()),
                        3 => producer.fill_trades(batch, time, [trade(price), trade(price + 0.5)].into_iter()),
                        _ => producer.fill_candles(batch, time - 1, time, [(id(0), bar(time, price))].into_iter()),
                    })?;
                }
                Ok(())
            }).unwrap();
        }
        drop(tx);
        while let Some(result) = rx.receive_mut(|block| engine.process_block(block)) { result.unwrap(); }
        assert_eq!(engine.strategy().calls, 72);
        assert_eq!(engine.strategy().seen.each_ref().map(Vec::len), [48, 48]);
    }

    #[test]
    fn look_back_is_off_unless_requested() {
        struct Plain;
        impl Strategy for Plain {
            fn on_snapshot(&mut self, view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {
                assert!(view.past(id(0), 0).is_none() && view.history(id(0)).is_none());
            }
        }
        let registry = registry(1);
        let mut engine = CentralEventEngine::new(&registry, 1, Plain);
        let mut batch = SnapshotBatch::new(1, 1);
        IndicatorProducer::new(&plan(), &registry).fill(&mut batch, 1, [(id(0), bar(1, 10.0))].into_iter()).unwrap();
        engine.process(&mut batch).unwrap();
        assert!(engine.look_back.is_none());
    }

    #[test]
    fn snapshot_kernels_match_direct_replay_including_crossovers_and_warmup() {
        let plan = IndicatorPlan::new(vec![
            IndicatorRequest { spec: IndicatorSpec::Ema(NonZeroUsize::new(2).unwrap()), usage: IndicatorUsage::Strategy },
            IndicatorRequest { spec: IndicatorSpec::Ema(NonZeroUsize::new(3).unwrap()), usage: IndicatorUsage::Strategy },
            IndicatorRequest { spec: IndicatorSpec::CrossAbove { left: 0, right: 1 }, usage: IndicatorUsage::Strategy },
            IndicatorRequest { spec: IndicatorSpec::Sma(NonZeroUsize::new(3).unwrap()), usage: IndicatorUsage::Optional },
        ]).unwrap();
        let mut direct = plan.instantiate();
        let mut snapshots = IndicatorProducer::new(&plan, &registry(1));
        let mut snapshot_batch = SnapshotBatch::new(1, 4);
        let original = snapshot_batch.snapshots[0].as_ptr();
        for (time, close) in [10.0, 12.0, 8.0, 7.0, 15.0, 17.0].into_iter().enumerate() {
            let input = [(id(0), bar(time as i64, close))];
            let expected = direct.update(input[0].1);
            snapshots.fill(&mut snapshot_batch, time as i64, input.into_iter()).unwrap();
            assert_eq!(snapshot_batch.snapshots[0], expected);
            assert_eq!(snapshot_batch.snapshots[0].as_ptr(), original);
        }
    }

    #[test]
    fn mixed_market_batches_keep_local_instrument_slots_independent() {
        let registry = MarketRegistry::new(vec![
            MarketDefinition::new("Binance", vec!["BTC".into()]).unwrap(),
            MarketDefinition::new("NSE", vec!["RELIANCE".into()]).unwrap(),
        ]).unwrap();
        let btc = registry.instrument(0, "BTC").unwrap();
        let reliance = registry.instrument(1, "RELIANCE").unwrap();
        assert_eq!(btc.slot, reliance.slot);
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut engine = CentralEventEngine::new(&registry, 1, Recorder::default());
        let mut batch = SnapshotBatch::new(2, 1);
        producer.fill(&mut batch, 0, [(btc, bar(0, 10.0)), (reliance, bar(0, 100.0))].into_iter()).unwrap();
        engine.process(&mut batch).unwrap();
        producer.fill(&mut batch, 1, [(reliance, bar(1, 120.0))].into_iter()).unwrap();
        engine.process(&mut batch).unwrap();
        assert_eq!(engine.market(0).unwrap().bars().closes(), &[10.0]);
        assert_eq!(engine.market(1).unwrap().bars().closes(), &[120.0]);
        assert_eq!(engine.latest_indicators(btc), Some(&[IndicatorValue::Scalar(10.0)][..]));
        assert_eq!(engine.latest_indicators(reliance), Some(&[IndicatorValue::Scalar(110.0)][..]));
        assert_eq!(engine.stats().events, 3);
        assert_eq!(producer.fill(&mut batch, 2, [(InstrumentId::new(2, 0), bar(2, 10.0))].into_iter()),
                   Err(EventError::UnknownInstrument));
    }

    #[test]
    fn strategy_orders_and_execution_reports_share_the_central_clock() {
        use crate::order::{Fill, OrderId, OrderKind, OrderRequest, OrderStatus, ReportKind, Side};
        #[derive(Default)]
        struct Signals { order: Option<OrderId>, updates: Vec<OrderStatus> }
        impl Strategy for Signals {
            fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
                if self.order.is_none() {
                    let instrument = view.iter().next().unwrap().instrument;
                    self.order = Some(orders.submit(OrderRequest {
                        instrument, side: Side::Buy, quantity_lots: 2, kind: OrderKind::Market,
                    }).unwrap());
                }
            }
            fn on_order_update(&mut self, update: &OrderUpdate, orders: &mut OrderActions<'_>) {
                assert_eq!(orders.order(update.order.id), Some(&update.order));
                self.updates.push(update.order.status);
            }
        }
        let registry = registry(1);
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut engine = CentralEventEngine::new(&registry, 1, Signals::default());
        let mut batch = SnapshotBatch::new(1, 1);
        producer.fill(&mut batch, 10, [(id(0), bar(10, 10.0))].into_iter()).unwrap();
        engine.process(&mut batch).unwrap();
        let order_id = match engine.next_order_command().unwrap().unwrap() {
            OrderCommand::Submit { order_id, timestamp_ns: 10, .. } => order_id,
            command => panic!("Unexpected command: {command:?}"),
        };
        let accepted = engine.process_simulated_order_update(order_id, 11, ReportKind::Accepted).unwrap().unwrap();
        assert_eq!(accepted.report.sequence, 1);
        let fill = ExecutionReport { order_id, sequence: 2, timestamp_ns: 12, kind: ReportKind::Fill(Fill { quantity_lots: 2, price_ticks: 10 }) };
        engine.process_order_report(fill).unwrap();
        assert_eq!(engine.process_order_report(fill).unwrap(), None);
        assert_eq!(engine.strategy().updates, vec![OrderStatus::Accepted, OrderStatus::Filled]);
        assert_eq!(engine.orders()[0].status, OrderStatus::Filled);
        producer.fill(&mut batch, 11, [(id(0), bar(11, 11.0))].into_iter()).unwrap();
        assert_eq!(engine.process(&mut batch), Err(EventError::OutOfOrder));
        assert_eq!(engine.stats().timestamp_ns, Some(12));
    }

    #[test]
    fn portfolio_gate_rejects_competing_orders_and_accounts_for_fills_before_callbacks() {
        use crate::execution::{ExecutionConfig, ExecutionUnits, LiquidityModel, SpreadModel};
        use crate::margin::MarginModel;
        use crate::order::{OrderKind, OrderRequest, OrderStatus, RejectionReason, Side};
        use crate::portfolio::{CollateralAccount, CollateralMode, InstrumentRisk};
        #[derive(Default)]
        struct Signals { sent: bool, rejected: usize, filled: usize }
        impl Strategy for Signals {
            fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
                if !self.sent {
                    assert!(view.portfolio().is_some());
                    let request = OrderRequest { instrument: id(0), side: Side::Buy, quantity_lots: 6, kind: OrderKind::Market };
                    orders.submit(request).unwrap();
                    orders.submit(request).unwrap();
                    self.sent = true;
                }
            }
            fn on_order_update(&mut self, update: &OrderUpdate, orders: &mut OrderActions<'_>) {
                match update.order.status {
                    OrderStatus::Rejected => {
                        assert_eq!(update.order.rejection_reason, Some(RejectionReason::InsufficientCash));
                        assert_eq!(orders.portfolio().unwrap().account(0).unwrap().reserved_cash, 636);
                        self.rejected += 1;
                    }
                    OrderStatus::Filled => {
                        assert_eq!(orders.portfolio().unwrap().position(id(0)).unwrap().quantity_lots, 6);
                        assert_eq!(orders.portfolio().unwrap().account(0).unwrap().cash, 370);
                        self.filled += 1;
                    }
                    _ => {}
                }
            }
        }
        let registry = registry(1);
        let config = PortfolioConfig {
            accounts: vec![CollateralAccount { name: "cash".into(), currency: "USD".into(), money_scale: 1, initial_cash: 1000, mode: CollateralMode::Cross }],
            models: vec![MarginModel::CashSpot], groups: vec![],
            instruments: vec![InstrumentRisk { instrument: id(0), account: 0, model: 0, price_tick: 1.0, tick_lot_value: 1, fee_bps: 0, market_order_buffer_bps: 600 }],
        };
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut engine = CentralEventEngine::with_portfolio(&registry, 1, Signals::default(), config).unwrap();
        let mut simulator = ExecutionSimulator::new(&registry, ExecutionConfig {
            liquidity: LiquidityModel::FixedLots(20), units: ExecutionUnits { price_tick: 1.0, quantity_lot: 1.0 },
            spread: SpreadModel::FixedPercent(0.0), slippage: crate::execution::SlippageModel::FixedPercent(5.0), latency_ns: 0, ..ExecutionConfig::default()
        }).unwrap();
        let mut batch = SnapshotBatch::new(1, 1);
        for time in 1..=2 {
            producer.fill_candles(&mut batch, time - 1, time, [(id(0), bar(time, 100.0))].into_iter()).unwrap();
            engine.process_with_simulator(&mut batch, &mut simulator).unwrap();
        }
        assert_eq!(engine.strategy().rejected, 1);
        assert_eq!(engine.strategy().filled, 1);
        let balance = engine.portfolio().unwrap().account(0).unwrap();
        assert_eq!(balance.reserved_cash, 0);
        assert_eq!(balance.equity().unwrap(), 970);
    }

    #[test]
    fn compact_staged_fill_is_hidden_until_portfolio_commit() {
        check_staged_fill("sync");
    }

    #[test]
    fn async_staged_fill_is_hidden_until_portfolio_commit() {
        check_staged_fill("async");
    }

    #[test]
    fn slot_staged_fill_is_hidden_until_portfolio_commit() {
        check_staged_fill("slots");
    }

    fn check_staged_fill(storage: &str) {
        use crate::margin::MarginModel;
        use crate::order::{OrderKind, OrderRequest, OrderStatus, Side};
        use crate::portfolio::{CollateralAccount, CollateralMode, InstrumentRisk};
        struct Submit;
        impl Strategy for Submit {
            fn on_snapshot(&mut self, _: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
                orders.submit(OrderRequest { instrument: id(0), side: Side::Buy, quantity_lots: 2, kind: OrderKind::Market }).unwrap();
            }
            fn on_order_update(&mut self, u: &OrderUpdate, orders: &mut OrderActions<'_>) {
                assert_eq!(orders.order(u.order.id), Some(&u.order));
                assert_eq!(orders.lookup(u.order.id), Ok(u.order));
            }
        }
        let registry = registry(1);
        let config = PortfolioConfig {
            accounts: vec![CollateralAccount { name: "cash".into(), currency: "USD".into(), money_scale: 1, initial_cash: 1000, mode: CollateralMode::Cross }],
            models: vec![MarginModel::CashSpot], groups: vec![],
            instruments: vec![InstrumentRisk { instrument: id(0), account: 0, model: 0, price_tick: 1.0, tick_lot_value: 1, fee_bps: 0, market_order_buffer_bps: 0 }],
        };
        let path = std::env::temp_dir().join(format!("bte-stage-{}-{}.bin", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let mut engine = CentralEventEngine::with_portfolio(&registry, 1, Submit, config).unwrap();
        match storage {
            "slots" => engine.enable_slot_orders(&path).unwrap(),
            "async" => engine.enable_async_compact_orders(&path).unwrap(),
            _ => engine.enable_compact_orders(&path).unwrap(),
        }
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut batch = SnapshotBatch::new(1, 1);
        let mut first = None;
        for t in 1..=2 {
            producer.fill(&mut batch, t, [(id(0), bar(t, 100.0))].into_iter()).unwrap();
            engine.process(&mut batch).unwrap();
            let Some(OrderCommand::Submit { order_id, .. }) = engine.next_order_command().unwrap() else { panic!() };
            let before = *engine.portfolio().unwrap().account(0).unwrap();
            let fill = |price_ticks| ReportKind::Fill(Fill { quantity_lots: 2, price_ticks });
            assert_eq!(engine.process_simulated_order_update(order_id, t, fill(0)),
                Err(OrderError::Portfolio(PortfolioError::InconsistentReport)));
            assert_eq!(engine.lookup_order(order_id).unwrap().status, OrderStatus::Pending);
            assert_eq!(*engine.portfolio().unwrap().account(0).unwrap(), before);
            let u = engine.process_simulated_order_update(order_id, t, fill(100)).unwrap().unwrap();
            assert_eq!(u.report.sequence, 1);
            first.get_or_insert(u);
        }
        let first = first.unwrap();
        engine.flush_order_archive().unwrap();
        assert_eq!(engine.lookup_order(first.order.id), Ok(first.order));
        assert_eq!(engine.portfolio().unwrap().account(0).unwrap().cash, 600);
        assert!(engine.orders().is_empty());
        std::fs::OpenOptions::new().write(true).open(&path).unwrap().set_len(0).unwrap();
        assert_eq!(engine.process_order_report(first.report), Err(OrderError::Archive(std::io::ErrorKind::UnexpectedEof)));
    }

    #[test]
    fn opening_gap_approves_affordable_partial_fills_before_competing_orders() {
        use crate::execution::{CandleModel, ExecutionConfig, ExecutionUnits, LiquidityModel, SlippageModel, SpreadModel};
        use crate::margin::MarginModel;
        use crate::order::{OrderKind, OrderRequest, OrderStatus, RejectionReason, Side};
        use crate::portfolio::{CollateralAccount, CollateralMode, InstrumentRisk};
        #[derive(Default)]
        struct Signals { callbacks: usize, cash_cancellations: usize }
        impl Strategy for Signals {
            fn on_snapshot(&mut self, _: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
                self.callbacks += 1;
                if self.callbacks == 1 {
                    for quantity_lots in [6, 4] {
                        orders.submit(OrderRequest { instrument: id(0), side: Side::Buy, quantity_lots, kind: OrderKind::Market }).unwrap();
                    }
                }
            }
            fn on_order_update(&mut self, update: &OrderUpdate, _: &mut OrderActions<'_>) {
                if update.report.kind == ReportKind::CancelledForCash { self.cash_cancellations += 1; }
            }
        }
        let registry = registry(1);
        let config = PortfolioConfig {
            accounts: vec![CollateralAccount { name: "cash".into(), currency: "USD".into(), money_scale: 1, initial_cash: 1000, mode: CollateralMode::Cross }],
            models: vec![MarginModel::CashSpot], groups: vec![],
            instruments: vec![InstrumentRisk { instrument: id(0), account: 0, model: 0, price_tick: 1.0, tick_lot_value: 1, fee_bps: 0, market_order_buffer_bps: 0 }],
        };
        let mut producer = IndicatorProducer::new(&plan(), &registry);
        let mut engine = CentralEventEngine::with_portfolio(&registry, 1, Signals::default(), config).unwrap();
        let mut simulator = ExecutionSimulator::new(&registry, ExecutionConfig {
            candle: CandleModel::PreviousVolumeAtOpen, liquidity: LiquidityModel::FixedLots(20),
            units: ExecutionUnits { price_tick: 1.0, quantity_lot: 1.0 }, spread: SpreadModel::FixedPercent(0.0),
            slippage: SlippageModel::None, latency_ns: 0, ..ExecutionConfig::default()
        }).unwrap();
        let mut batch = SnapshotBatch::new(1, 1);
        producer.fill_candles(&mut batch, 0, 1, [(id(0), bar(1, 100.0))].into_iter()).unwrap();
        engine.process_with_simulator(&mut batch, &mut simulator).unwrap();
        assert_eq!(engine.portfolio().unwrap().account(0).unwrap().reserved_cash, 1000);
        producer.fill_opens(&mut batch, 1, [(id(0), 200.0)].into_iter()).unwrap();
        engine.process_with_simulator(&mut batch, &mut simulator).unwrap();
        assert_eq!(engine.orders()[0].filled_lots, 3);
        assert_eq!(engine.orders()[1].filled_lots, 2);
        assert!(engine.orders().iter().all(|order| order.status == OrderStatus::Cancelled
            && order.rejection_reason == Some(RejectionReason::InsufficientCash) && order.updated_ns == 1));
        assert_eq!(engine.portfolio().unwrap().account(0).unwrap().cash, 0);
        assert_eq!(engine.portfolio().unwrap().account(0).unwrap().reserved_cash, 0);
        assert_eq!(engine.strategy().callbacks, 1);
        assert_eq!(engine.strategy().cash_cancellations, 2);
        assert_eq!(engine.latest_indicators(id(0)), Some(&[IndicatorValue::Scalar(100.0)][..]));
        assert_eq!(engine.stats().opening_events, 1);
        assert_eq!(engine.market(0).unwrap().bars().bar(0), Some(bar(1, 100.0)));
    }

    #[test]
    fn a_fill_at_the_same_close_never_spends_more_cash_than_there_is() {
        use crate::execution::{CandleModel, ExecutionConfig, ExecutionUnits, LiquidityModel, MarketTimeInForce, SlippageModel, SpreadModel};
        use crate::margin::MarginModel;
        use crate::order::{OrderKind, OrderRequest, OrderStatus, RejectionReason, Side};
        use crate::portfolio::{CollateralAccount, CollateralMode, InstrumentRisk};
        struct Buys(Vec<(u32, u64)>);
        impl Strategy for Buys {
            fn on_snapshot(&mut self, _: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
                for &(slot, quantity_lots) in &self.0 {
                    orders.submit(OrderRequest { instrument: id(slot), side: Side::Buy, quantity_lots, kind: OrderKind::Market }).unwrap();
                }
            }
        }
        // Every close is 100, and the spread makes a purchase cost 110.
        let buy = |purchases: &[(u32, u64)], lots, market_time_in_force| {
            let registry = registry(2);
            let config = PortfolioConfig {
                accounts: vec![CollateralAccount { name: "cash".into(), currency: "USD".into(), money_scale: 1, initial_cash: 1020, mode: CollateralMode::Cross }],
                models: vec![MarginModel::CashSpot], groups: vec![],
                instruments: [0, 1].map(|slot| InstrumentRisk { instrument: id(slot), account: 0, model: 0, price_tick: 1.0, tick_lot_value: 1, fee_bps: 0, market_order_buffer_bps: 0 }).to_vec(),
            };
            let mut producer = IndicatorProducer::new(&plan(), &registry);
            let mut engine = CentralEventEngine::with_portfolio(&registry, 1, Buys(purchases.to_vec()), config).unwrap();
            let mut simulator = ExecutionSimulator::new(&registry, ExecutionConfig {
                candle: CandleModel::SameClose, liquidity: LiquidityModel::FixedLots(lots), market_time_in_force,
                units: ExecutionUnits { price_tick: 1.0, quantity_lot: 1.0 }, spread: SpreadModel::FixedPercent(20.0),
                slippage: SlippageModel::None, latency_ns: 0, ..ExecutionConfig::default()
            }).unwrap();
            let mut batch = SnapshotBatch::new(2, 1);
            producer.fill_candles(&mut batch, 0, 1, [0, 1].map(|slot| (id(slot), bar(1, 100.0))).into_iter()).unwrap();
            engine.process_with_simulator(&mut batch, &mut simulator).unwrap();
            let account = engine.portfolio().unwrap().account(0).unwrap();
            (engine.orders().iter().map(|order| (order.filled_lots, order.status, order.rejection_reason)).collect::<Vec<_>>(), account.cash, account.reserved_cash)
        };
        // At 100 the first two take almost all the cash and the third is refused.
        // At 110 only 5 of the first 6 can be paid.
        let short = Some(RejectionReason::InsufficientCash);
        assert_eq!(buy(&[(0, 6), (0, 4), (0, 1)], 20, MarketTimeInForce::GoodTillCancelled),
            (vec![(5, OrderStatus::Cancelled, short), (4, OrderStatus::Filled, None), (0, OrderStatus::Rejected, short)], 30, 0));
        // The market has only 2 of the first 8. The cash that was set aside for
        // the other 6 is free again in time to pay for all of the next order.
        assert_eq!(buy(&[(0, 8), (1, 2)], 2, MarketTimeInForce::ImmediateOrCancel),
            (vec![(2, OrderStatus::Cancelled, None), (2, OrderStatus::Filled, None)], 580, 0));
    }
}
