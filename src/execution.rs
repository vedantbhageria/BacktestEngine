//! Deterministic simulated execution. The central consumer owns this module;
//! trade, candle, quote and depth inputs are already in chronological order.

use crate::history::Bar;
use crate::market::{InstrumentId, MarketRegistry, Quote, Trade};
use crate::order::{Fill, OrderCommand, OrderId, OrderKind, OrderRecord, OrderRequest, OrderError, ReportKind, Side};
use crate::portfolio::CashDecision;
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LiquidityModel {
    VolumeParticipation { percent: f64, missing_trade_lots: Option<u64> },
    FixedLots(u64),
    TopOfBook,
    Depth,
}

/// Spread is the full bid/ask width as a percentage of the reference price.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SpreadModel {
    FixedPercent(f64),
    ObservedOrFixedPercent(f64),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SlippageModel { FixedPercent(f64), None }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandleModel {
    CompletedVolume,
    PreviousVolumeAtOpen,
    /// A new order is tried at once, at the close its strategy just saw. What
    /// does not fill then waits, as with `CompletedVolume`. Latency must be 0,
    /// because an order that takes time to arrive misses that close.
    SameClose,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestingLimitModel { Touch, TradeThrough, QueueAhead { lots: u64 } }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketTimeInForce { GoodTillCancelled, ImmediateOrCancel }

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutionUnits {
    pub price_tick: f64,
    pub quantity_lot: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutionConfig {
    pub liquidity: LiquidityModel,
    pub spread: SpreadModel,
    pub slippage: SlippageModel,
    pub candle: CandleModel,
    pub resting_limit: RestingLimitModel,
    /// For book models, resting limits still use observed trade prints.
    pub resting_trade_participation_percent: f64,
    pub market_time_in_force: MarketTimeInForce,
    pub latency_ns: i64,
    pub units: ExecutionUnits,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            liquidity: LiquidityModel::VolumeParticipation { percent: 10.0, missing_trade_lots: None },
            spread: SpreadModel::FixedPercent(0.1),
            slippage: SlippageModel::FixedPercent(0.05), // 5 bps
            candle: CandleModel::CompletedVolume,
            resting_limit: RestingLimitModel::TradeThrough,
            resting_trade_participation_percent: 10.0,
            market_time_in_force: MarketTimeInForce::GoodTillCancelled,
            latency_ns: 5_000_000,
            units: ExecutionUnits { price_tick: 0.01, quantity_lot: 0.001 },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DepthLevel { pub price: f64, pub quantity: f64 }

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionError {
    InvalidConfiguration,
    InvalidMarketData,
    UnknownInstrument,
    UnknownOrder,
    TimeOverflow,
    Order(OrderError),
    Event(crate::event_engine::EventError),
    Market(crate::market::MarketError),
}

impl std::fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for ExecutionError {}
impl From<OrderError> for ExecutionError { fn from(error: OrderError) -> Self { Self::Order(error) } }
impl From<crate::event_engine::EventError> for ExecutionError {
    fn from(error: crate::event_engine::EventError) -> Self { Self::Event(error) }
}
impl From<crate::market::MarketError> for ExecutionError {
    fn from(error: crate::market::MarketError) -> Self { Self::Market(error) }
}

#[derive(Debug, Clone, Copy)]
struct WorkingOrder {
    id: OrderId,
    request: OrderRequest,
    eligible_ns: i64,
    remaining: u64,
    ahead: u64,
}

#[derive(Debug, Clone, Copy)]
struct AvailableLevel { price: f64, displayed: u64, remaining: u64 }

#[derive(Default)]
struct BookSide {
    levels: Vec<AvailableLevel>,
    scratch: Vec<AvailableLevel>,
}

#[derive(Default)]
struct InstrumentExecution {
    started: bool,
    orders: VecDeque<WorkingOrder>,
    previous_volume: Option<u64>,
    open_start_ns: Option<i64>,
    /// Lots already filled out of the newest candle's share of volume.
    budget_used: u64,
    quote: Option<Quote>,
    bids: BookSide,
    asks: BookSide,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SimulatedReport {
    pub order: OrderId,
    pub timestamp_ns: i64,
    pub kind: ReportKind,
}

/// All queues are per instrument, so sparse events visit only affected orders.
/// A single report queue is reused by the central consumer.
pub struct ExecutionSimulator {
    config: ExecutionConfig,
    markets: Vec<Vec<InstrumentExecution>>,
    reports: VecDeque<SimulatedReport>,
    units: Vec<Vec<ExecutionUnits>>,
}

fn percentage(value: f64, max: f64) -> bool { value.is_finite() && value >= 0.0 && value <= max }
fn valid_units(units: ExecutionUnits) -> bool {
    units.price_tick.is_finite() && units.price_tick > 0.0 && units.quantity_lot.is_finite() && units.quantity_lot > 0.0
}

impl ExecutionSimulator {
    pub fn new(registry: &MarketRegistry, config: ExecutionConfig) -> Result<Self, ExecutionError> {
        let spread = match config.spread { SpreadModel::FixedPercent(value) | SpreadModel::ObservedOrFixedPercent(value) => value };
        let slippage = match config.slippage { SlippageModel::FixedPercent(value) => value, SlippageModel::None => 0.0 };
        let liquidity = match config.liquidity {
            LiquidityModel::VolumeParticipation { percent, .. } => percentage(percent, 100.0),
            _ => true,
        };
        if !valid_units(config.units) || !liquidity || !percentage(spread, 100.0)
            || !percentage(slippage, 100.0) || slippage == 100.0 || config.latency_ns < 0
            || (config.candle == CandleModel::SameClose && config.latency_ns != 0)
            || !percentage(config.resting_trade_participation_percent, 100.0) {
            return Err(ExecutionError::InvalidConfiguration);
        }
        Ok(Self {
            config,
            markets: registry.markets().iter().map(|market| (0..market.len()).map(|_| InstrumentExecution::default()).collect()).collect(),
            units: registry.markets().iter().map(|market| vec![config.units; market.len()]).collect(),
            reports: VecDeque::new(),
        })
    }

    pub fn config(&self) -> ExecutionConfig { self.config }

    /// Instrument tick/lot scales can be configured before that instrument has
    /// received market data or working orders.
    pub fn set_units(&mut self, id: InstrumentId, units: ExecutionUnits) -> Result<(), ExecutionError> {
        let state = self.markets.get(id.market as usize).and_then(|market| market.get(id.slot as usize))
            .ok_or(ExecutionError::UnknownInstrument)?;
        if !valid_units(units) || state.started {
            return Err(ExecutionError::InvalidConfiguration);
        }
        self.units[id.market as usize][id.slot as usize] = units;
        Ok(())
    }

    pub fn reserve_per_instrument(&mut self, orders: usize, depth_levels: usize) {
        for market in &mut self.markets {
            for state in market {
                state.orders.reserve(orders);
                state.bids.levels.reserve(depth_levels);
                state.bids.scratch.reserve(depth_levels);
                state.asks.levels.reserve(depth_levels);
                state.asks.scratch.reserve(depth_levels);
            }
        }
        self.reports.reserve(orders);
    }

    pub(crate) fn units(&self, id: InstrumentId) -> Result<ExecutionUnits, ExecutionError> {
        self.units.get(id.market as usize).and_then(|market| market.get(id.slot as usize)).copied().ok_or(ExecutionError::UnknownInstrument)
    }

    pub(crate) fn handle_command(&mut self, command: OrderCommand, record: OrderRecord) -> Result<(), ExecutionError> {
        let id = record.request.instrument;
        let state = self.markets.get_mut(id.market as usize).and_then(|market| market.get_mut(id.slot as usize))
            .ok_or(ExecutionError::UnknownInstrument)?;
        match command {
            OrderCommand::Submit { order_id, timestamp_ns, request } => {
                let eligible_ns = timestamp_ns.checked_add(self.config.latency_ns);
                if eligible_ns.is_none() || matches!(request.kind, OrderKind::Limit { price_ticks } if price_ticks <= 0) {
                    self.reports.push_back(SimulatedReport { order: order_id, timestamp_ns, kind: ReportKind::Rejected(crate::order::RejectionReason::Invalid) });
                    return Ok(());
                }
                state.started = true;
                let eligible_ns = eligible_ns.unwrap();
                let ahead = match self.config.resting_limit { RestingLimitModel::QueueAhead { lots } => lots, _ => 0 };
                state.orders.push_back(WorkingOrder { id: order_id, request, eligible_ns, remaining: request.quantity_lots, ahead });
                self.reports.push_back(SimulatedReport { order: order_id, timestamp_ns, kind: ReportKind::Accepted });
            }
            OrderCommand::Cancel { order_id, timestamp_ns } => {
                if let Some(index) = state.orders.iter().position(|order| order.id == order_id) {
                    state.orders.remove(index);
                    self.reports.push_back(SimulatedReport { order: order_id, timestamp_ns, kind: ReportKind::Cancelled });
                } else if !record.status.is_terminal() { return Err(ExecutionError::UnknownOrder); }
            }
        }
        Ok(())
    }

    pub(crate) fn next_report(&mut self) -> Option<SimulatedReport> { self.reports.pop_front() }

    pub(crate) fn validate_candle(&self, id: InstrumentId, start_ns: i64, bar: Bar) -> Result<(), ExecutionError> {
        let units = self.units(id)?;
        if start_ns > bar.timestamp_ns || ![bar.open, bar.high, bar.low, bar.close].iter().all(|price| valid_price(*price, units))
            || bar.low > bar.open.min(bar.close) || bar.high < bar.open.max(bar.close)
            || lots(bar.volume, units).is_none() {
            return Err(ExecutionError::InvalidMarketData);
        }
        Ok(())
    }

    pub(crate) fn validate_trade(&self, id: InstrumentId, trade: Trade, quantity_known: bool) -> Result<(), ExecutionError> {
        let units = self.units(id)?;
        if !valid_price(trade.price, units) || (quantity_known && lots(trade.quantity, units).is_none()) {
            return Err(ExecutionError::InvalidMarketData);
        }
        Ok(())
    }

    pub(crate) fn validate_open(&self, id: InstrumentId, timestamp_ns: i64, price: f64) -> Result<(), ExecutionError> {
        let units = self.units(id)?;
        let state = &self.markets[id.market as usize][id.slot as usize];
        if !valid_price(price, units) || state.open_start_ns == Some(timestamp_ns) { return Err(ExecutionError::InvalidMarketData); }
        Ok(())
    }

    /// The opening event contains only its price and timestamp. The liquidity
    /// estimate is from the previous completed candle.
    pub(crate) fn open(&mut self, id: InstrumentId, timestamp_ns: i64, reference: f64,
                       execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
        let config = self.config;
        let units = self.units[id.market as usize][id.slot as usize];
        let state = &mut self.markets[id.market as usize][id.slot as usize];
        if state.open_start_ns == Some(timestamp_ns) { return Err(ExecutionError::InvalidMarketData); }
        state.started = true;
        state.open_start_ns = Some(timestamp_ns);
        state.budget_used = 0;
        if config.candle != CandleModel::PreviousVolumeAtOpen || state.orders.is_empty() { return Ok(()); }
        let Some(mut budget) = volume_budget(config.liquidity, state.previous_volume, false) else { return Ok(()); };
        let initial_budget = budget;
        match_orders(&mut state.orders, |order| {
            if order.eligible_ns > timestamp_ns { return Ok(true); }
            let quote = state.quote.filter(|quote| quote.timestamp_ns == timestamp_ns);
            let price = taking_price(config, units, order.request.side, reference, quote);
            let resting = price.is_none_or(|price| !within_limit(order.request.kind, order.request.side, price));
            let available = if resting {
                resting_limit_price(config.resting_limit, order.request, reference, reference, units)
            } else { price };
            if let Some(price) = available {
                fill_from_budget(order, &mut budget, price, resting, timestamp_ns, execute)?;
            }
            Ok(finish_market_order(config, order, timestamp_ns, &mut self.reports))
        })?;
        state.budget_used = initial_budget - budget;
        Ok(())
    }

    pub(crate) fn candle(&mut self, id: InstrumentId, start_ns: i64, bar: Bar,
                         execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
        let config = self.config;
        let units = self.units[id.market as usize][id.slot as usize];
        let state = &mut self.markets[id.market as usize][id.slot as usize];
        state.started = true;
        let volume = lots(bar.volume, units).expect("Validated volume");
        state.previous_volume = Some(volume);
        // What the opening price already filled comes out of the same share.
        if state.open_start_ns.take() != Some(start_ns) { state.budget_used = 0; }
        if state.orders.is_empty() { return Ok(()); }
        let Some(share) = volume_budget(config.liquidity, Some(volume), false) else { return Ok(()); };
        let available = share.saturating_sub(state.budget_used);
        let mut budget = available;
        match_orders(&mut state.orders, |order| {
            if order.eligible_ns > start_ns { return Ok(true); }
            let previous_open = config.candle == CandleModel::PreviousVolumeAtOpen;
            if previous_open && order.request.kind == OrderKind::Market { return Ok(true); }
            let price = taking_price(config, units, order.request.side, bar.close, None);
            let resting = previous_open || price.is_none_or(|price| !within_limit(order.request.kind, order.request.side, price));
            let available_price = if resting {
                resting_limit_price(config.resting_limit, order.request, bar.low, bar.high, units)
            } else { price };
            if let Some(price) = available_price {
                fill_from_budget(order, &mut budget, price, resting, bar.timestamp_ns, execute)?;
            }
            Ok(finish_market_order(config, order, bar.timestamp_ns, &mut self.reports))
        })?;
        state.budget_used += available - budget;
        Ok(())
    }

    pub(crate) fn fills_new_orders(&self) -> bool { self.config.candle == CandleModel::SameClose }

    /// Tries one order that was accepted after `bar` had ended, at its close.
    /// The order did not exist during the candle, so the high and low cannot
    /// fill it. What is left of the order waits for the next candle.
    pub(crate) fn new_order(&mut self, id: InstrumentId, order: OrderId, bar: Bar,
                            execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
        let config = self.config;
        let units = self.units[id.market as usize][id.slot as usize];
        let state = &mut self.markets[id.market as usize][id.slot as usize];
        // Orders arrive, and therefore wait, in the order of their numbers.
        let Ok(index) = state.orders.binary_search_by_key(&order.value(), |order| order.id.value()) else { return Ok(()); };
        let Some(share) = volume_budget(config.liquidity, state.previous_volume, false) else { return Ok(()); };
        let available = share.saturating_sub(state.budget_used);
        let mut budget = available;
        let order = &mut state.orders[index];
        let price = taking_price(config, units, order.request.side, bar.close, None);
        if let Some(price) = price.filter(|&price| within_limit(order.request.kind, order.request.side, price)) {
            fill_from_budget(order, &mut budget, price, false, bar.timestamp_ns, execute)?;
        }
        if !finish_market_order(config, order, bar.timestamp_ns, &mut self.reports) { state.orders.remove(index); }
        state.budget_used += available - budget;
        Ok(())
    }

    pub(crate) fn trade(&mut self, id: InstrumentId, trade: Trade, quantity_known: bool, aggressor: Option<Side>,
                        execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
        let config = self.config;
        let units = self.units[id.market as usize][id.slot as usize];
        let state = &mut self.markets[id.market as usize][id.slot as usize];
        state.started = true;
        if state.orders.is_empty() { return Ok(()); }
        let volume = quantity_known.then(|| lots(trade.quantity, units).expect("Validated quantity"));
        let book_model = matches!(config.liquidity, LiquidityModel::TopOfBook | LiquidityModel::Depth);
        let mut budget = if book_model {
            participation(volume.unwrap_or(0), config.resting_trade_participation_percent)
        } else { volume_budget(config.liquidity, volume, true).unwrap_or(0) };
        match_orders(&mut state.orders, |order| {
            if order.eligible_ns > trade.timestamp_ns { return Ok(true); }
            let price = taking_price(config, units, order.request.side, trade.price, state.quote);
            let resting = book_model || price.is_none_or(|price| !within_limit(order.request.kind, order.request.side, price));
            let available_price = if resting {
                if aggressor.is_some_and(|side| side == order.request.side) { None }
                else { resting_limit_price(config.resting_limit, order.request, trade.price, trade.price, units) }
            } else { price };
            if let Some(price) = available_price {
                fill_from_budget(order, &mut budget, price, resting, trade.timestamp_ns, execute)?;
            }
            Ok(if book_model { order.remaining != 0 }
               else { finish_market_order(config, order, trade.timestamp_ns, &mut self.reports) })
        })
    }

    pub(crate) fn validate_quote(&self, id: InstrumentId, quote: Quote) -> Result<(), ExecutionError> {
        let units = self.units(id)?;
        if !valid_price(quote.bid, units) || !valid_price(quote.ask, units) || quote.bid > quote.ask
            || lots(quote.bid_size, units).is_none() || lots(quote.ask_size, units).is_none() {
            return Err(ExecutionError::InvalidMarketData);
        }
        Ok(())
    }

    pub(crate) fn quote(&mut self, id: InstrumentId, quote: Quote,
                        execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
        let units = self.units[id.market as usize][id.slot as usize];
        let state = &mut self.markets[id.market as usize][id.slot as usize];
        state.started = true;
        state.quote = Some(quote);
        if !matches!(self.config.liquidity, LiquidityModel::TopOfBook) { return Ok(()); }
        update_levels(&mut state.bids, &[DepthLevel { price: quote.bid, quantity: quote.bid_size }], units, Side::Buy);
        update_levels(&mut state.asks, &[DepthLevel { price: quote.ask, quantity: quote.ask_size }], units, Side::Sell);
        match_book(self.config, units, state, quote.timestamp_ns, &mut self.reports, execute)
    }

    pub(crate) fn validate_depth(&self, id: InstrumentId, bids: &[DepthLevel], asks: &[DepthLevel]) -> Result<(), ExecutionError> {
        let units = self.units(id)?;
        if !bids.iter().chain(asks).all(|level| valid_price(level.price, units) && lots(level.quantity, units).is_some())
            || bids.windows(2).any(|pair| pair[0].price <= pair[1].price)
            || asks.windows(2).any(|pair| pair[0].price >= pair[1].price)
            || bids.first().zip(asks.first()).is_some_and(|(bid, ask)| bid.price > ask.price) {
            return Err(ExecutionError::InvalidMarketData);
        }
        Ok(())
    }

    pub(crate) fn depth(&mut self, id: InstrumentId, timestamp_ns: i64, bids: &[DepthLevel], asks: &[DepthLevel],
                        execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
        let units = self.units[id.market as usize][id.slot as usize];
        let state = &mut self.markets[id.market as usize][id.slot as usize];
        state.started = true;
        state.quote = bids.first().zip(asks.first()).map(|(bid, ask)| Quote {
            timestamp_ns, bid: bid.price, ask: ask.price, bid_size: bid.quantity, ask_size: ask.quantity,
        });
        if !matches!(self.config.liquidity, LiquidityModel::Depth) { return Ok(()); }
        update_levels(&mut state.bids, bids, units, Side::Buy);
        update_levels(&mut state.asks, asks, units, Side::Sell);
        match_book(self.config, units, state, timestamp_ns, &mut self.reports, execute)
    }
}

fn valid_price(price: f64, units: ExecutionUnits) -> bool {
    price.is_finite() && price > 0.0 && price / units.price_tick < i64::MAX as f64 / 4.0
}

fn lots(quantity: f64, units: ExecutionUnits) -> Option<u64> {
    let value = quantity / units.quantity_lot;
    (value.is_finite() && value >= 0.0 && value < u64::MAX as f64).then(|| value.floor() as u64)
}

fn participation(volume: u64, percent: f64) -> u64 {
    ((volume as f64 * percent / 100.0).floor() as u64).min(volume)
}

fn volume_budget(model: LiquidityModel, volume: Option<u64>, trade: bool) -> Option<u64> {
    match model {
        LiquidityModel::VolumeParticipation { percent, missing_trade_lots } => {
            volume.or(if trade { missing_trade_lots } else { None }).map(|lots| participation(lots, percent))
        }
        LiquidityModel::FixedLots(lots) => Some(lots),
        LiquidityModel::TopOfBook | LiquidityModel::Depth => None,
    }
}

fn price_ticks(units: ExecutionUnits, price: f64, side: Side) -> Option<i64> {
    let ticks = price / units.price_tick;
    let nearest = ticks.round();
    // Decimal ticks such as 0.01 cannot always be represented exactly as f64.
    // Snap only machine-precision differences before adverse tick rounding.
    let rounded = if (ticks - nearest).abs() <= 4.0 * f64::EPSILON * ticks.abs() {
        nearest
    } else { match side { Side::Buy => ticks.ceil(), Side::Sell => ticks.floor() } };
    (rounded.is_finite() && rounded > 0.0 && rounded < i64::MAX as f64).then(|| rounded as i64)
}

fn slipped_price(config: ExecutionConfig, units: ExecutionUnits, side: Side, reference: f64) -> Option<i64> {
    let percent = match config.slippage { SlippageModel::FixedPercent(value) => value, SlippageModel::None => 0.0 };
    let direction = if side == Side::Buy { 1.0 } else { -1.0 };
    price_ticks(units, reference * (1.0 + direction * percent / 100.0), side)
}

fn taking_price(config: ExecutionConfig, units: ExecutionUnits, side: Side, reference: f64, quote: Option<Quote>) -> Option<i64> {
    let direction = if side == Side::Buy { 1.0 } else { -1.0 };
    let base = match config.spread {
        SpreadModel::ObservedOrFixedPercent(_) if quote.is_some() => {
            let quote = quote.unwrap();
            if side == Side::Buy { quote.ask } else { quote.bid }
        }
        SpreadModel::FixedPercent(percent) | SpreadModel::ObservedOrFixedPercent(percent) => reference * (1.0 + direction * percent / 200.0),
    };
    slipped_price(config, units, side, base)
}

fn within_limit(kind: OrderKind, side: Side, price: i64) -> bool {
    match kind {
        OrderKind::Market => true,
        OrderKind::Limit { price_ticks } => if side == Side::Buy { price <= price_ticks } else { price >= price_ticks },
    }
}

fn resting_limit_price(model: RestingLimitModel, request: OrderRequest, low: f64, high: f64, units: ExecutionUnits) -> Option<i64> {
    let OrderKind::Limit { price_ticks } = request.kind else { return None; };
    if price_ticks <= 0 { return None; }
    let limit = price_ticks as f64 * units.price_tick;
    let touched = match (request.side, model) {
        (Side::Buy, RestingLimitModel::Touch | RestingLimitModel::QueueAhead { .. }) => low <= limit,
        (Side::Sell, RestingLimitModel::Touch | RestingLimitModel::QueueAhead { .. }) => high >= limit,
        (Side::Buy, RestingLimitModel::TradeThrough) => low < limit,
        (Side::Sell, RestingLimitModel::TradeThrough) => high > limit,
    };
    touched.then_some(price_ticks)
}

fn fill_from_budget(order: &mut WorkingOrder, budget: &mut u64, price: i64, resting: bool, timestamp_ns: i64,
                    execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
    if resting {
        let ahead = order.ahead.min(*budget);
        order.ahead -= ahead;
        *budget -= ahead;
    }
    let quantity = order.remaining.min(*budget);
    if quantity == 0 { return Ok(()); }
    let decision = execute(order.id, Fill { quantity_lots: quantity, price_ticks: price }, timestamp_ns)?;
    debug_assert!(decision.lots <= quantity);
    order.remaining -= decision.lots;
    *budget -= decision.lots;
    if decision.cancel_remainder { order.remaining = 0; }
    Ok(())
}

fn match_orders(orders: &mut VecDeque<WorkingOrder>, mut update: impl FnMut(&mut WorkingOrder) -> Result<bool, ExecutionError>)
    -> Result<(), ExecutionError> {
    let mut result = Ok(());
    orders.retain_mut(|order| {
        if result.is_err() { return true; }
        match update(order) {
            Ok(keep) => keep,
            Err(error) => { result = Err(error); true }
        }
    });
    result
}

fn finish_market_order(config: ExecutionConfig, order: &WorkingOrder, timestamp_ns: i64, reports: &mut VecDeque<SimulatedReport>) -> bool {
    if order.remaining == 0 { return false; }
    if order.request.kind == OrderKind::Market && config.market_time_in_force == MarketTimeInForce::ImmediateOrCancel {
        reports.push_back(SimulatedReport { order: order.id, timestamp_ns, kind: ReportKind::Cancelled });
        return false;
    }
    true
}

/// Retain consumed quantities on repeated book snapshots. New displayed size
/// or newly appearing prices replenish the shared budget.
fn update_levels(book: &mut BookSide, incoming: &[DepthLevel], units: ExecutionUnits, side: Side) {
    book.scratch.clear();
    let mut previous = 0;
    for level in incoming {
        let displayed = lots(level.quantity, units).expect("Validated book quantity");
        while book.levels.get(previous).is_some_and(|old| {
            if side == Side::Buy { old.price > level.price } else { old.price < level.price }
        }) { previous += 1; }
        let remaining = if let Some(old) = book.levels.get(previous).filter(|old| old.price == level.price) {
            previous += 1;
            old.remaining.saturating_add(displayed.saturating_sub(old.displayed)).min(displayed)
        } else { displayed };
        book.scratch.push(AvailableLevel { price: level.price, displayed, remaining });
    }
    std::mem::swap(&mut book.levels, &mut book.scratch);
}

fn match_book(config: ExecutionConfig, units: ExecutionUnits, state: &mut InstrumentExecution, timestamp_ns: i64, reports: &mut VecDeque<SimulatedReport>,
              execute: &mut impl FnMut(OrderId, Fill, i64) -> Result<CashDecision, ExecutionError>) -> Result<(), ExecutionError> {
    match_orders(&mut state.orders, |order| {
        if order.eligible_ns > timestamp_ns { return Ok(true); }
        let levels = if order.request.side == Side::Buy { &mut state.asks.levels } else { &mut state.bids.levels };
        for level in levels {
            let Some(price) = slipped_price(config, units, order.request.side, level.price) else { continue; };
            if !within_limit(order.request.kind, order.request.side, price) { break; }
            fill_from_budget(order, &mut level.remaining, price, false, timestamp_ns, execute)?;
            if order.remaining == 0 { break; }
        }
        Ok(finish_market_order(config, order, timestamp_ns, reports))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_engine::{CentralEventEngine, IndicatorProducer, SnapshotBatch, SnapshotView, Strategy};
    use crate::indicator_plan::IndicatorPlan;
    use crate::market::MarketDefinition;
    use crate::order::{OrderActions, OrderStatus, OrderUpdate};

    const ID: InstrumentId = InstrumentId::new(0, 0);

    struct TestStrategy { request: OrderRequest, sent: bool }
    impl TestStrategy {
        fn submit(&mut self, orders: &mut OrderActions<'_>) {
            if !self.sent { orders.submit(self.request).unwrap(); self.sent = true; }
        }
    }
    impl Strategy for TestStrategy {
        fn on_snapshot(&mut self, _: &SnapshotView<'_>, orders: &mut OrderActions<'_>) { self.submit(orders); }
        fn on_quote(&mut self, _: InstrumentId, _: Quote, orders: &mut OrderActions<'_>) { self.submit(orders); }
    }

    /// Sends the next list of orders at every callback, and `answer` at the first fill.
    struct Scripted { plan: std::vec::IntoIter<Vec<OrderRequest>>, answer: Option<OrderRequest> }
    impl Strategy for Scripted {
        fn on_snapshot(&mut self, _: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
            for request in self.plan.next().unwrap_or_default() { orders.submit(request).unwrap(); }
        }
        fn on_order_update(&mut self, update: &OrderUpdate, orders: &mut OrderActions<'_>) {
            if matches!(update.report.kind, ReportKind::Fill(_)) && let Some(request) = self.answer.take() { orders.submit(request).unwrap(); }
        }
    }

    struct Fixture<S = TestStrategy> {
        engine: CentralEventEngine<S>,
        producer: IndicatorProducer,
        simulator: ExecutionSimulator,
        batch: SnapshotBatch,
    }
    impl Fixture {
        fn new(config: ExecutionConfig, quantity_lots: u64, kind: OrderKind) -> Self {
            Self::with(config, TestStrategy { request: OrderRequest { instrument: ID, side: Side::Buy, quantity_lots, kind }, sent: false })
        }
    }
    impl Fixture<Scripted> {
        fn scripted(config: ExecutionConfig, plan: Vec<Vec<OrderRequest>>, answer: Option<OrderRequest>) -> Self {
            Self::with(config, Scripted { plan: plan.into_iter(), answer })
        }
        /// Lots filled, time of the last change and status of every order.
        fn orders(&self) -> Vec<(u64, i64, OrderStatus)> {
            self.engine.orders().iter().map(|order| (order.filled_lots, order.updated_ns, order.status)).collect()
        }
    }
    impl<S: Strategy> Fixture<S> {
        fn with(config: ExecutionConfig, strategy: S) -> Self {
            let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["BTC".into(), "ETH".into()]).unwrap()]).unwrap();
            Self {
                engine: CentralEventEngine::new(&registry, 0, strategy),
                producer: IndicatorProducer::new(&IndicatorPlan::new(vec![]).unwrap(), &registry),
                simulator: ExecutionSimulator::new(&registry, config).unwrap(),
                batch: SnapshotBatch::new(2, 0),
            }
        }
        fn candle(&mut self, start: i64, close: i64, volume: f64) { self.candles(start, close, volume, &[0]); }
        fn candles(&mut self, start: i64, close: i64, volume: f64, slots: &[u32]) {
            let bar = Bar { timestamp_ns: close, open: 100.0, high: 101.0, low: 99.0, close: 100.0, volume };
            self.producer.fill_candles(&mut self.batch, start, close, slots.iter().map(|&slot| (InstrumentId::new(0, slot), bar))).unwrap();
            self.engine.process_with_simulator(&mut self.batch, &mut self.simulator).unwrap();
        }
        fn open(&mut self, timestamp_ns: i64, price: f64) {
            self.producer.fill_opens(&mut self.batch, timestamp_ns, [(ID, price)].into_iter()).unwrap();
            self.engine.process_with_simulator(&mut self.batch, &mut self.simulator).unwrap();
        }
        fn trade(&mut self, timestamp_ns: i64, price: f64, quantity: Option<f64>, aggressor: Option<Side>) {
            let trade = Trade { timestamp_ns, price, quantity: quantity.unwrap_or(0.0) };
            self.producer.fill_trades(&mut self.batch, timestamp_ns, [(ID, trade, quantity.is_some(), aggressor)].into_iter()).unwrap();
            self.engine.process_with_simulator(&mut self.batch, &mut self.simulator).unwrap();
        }
        fn quote(&mut self, timestamp_ns: i64, ask_size: f64) {
            self.engine.process_quote_with_simulator(ID, Quote { timestamp_ns, bid: 99.0, ask: 100.0, bid_size: 10.0, ask_size }, &mut self.simulator).unwrap();
        }
        fn order(&self) -> OrderRecord { self.engine.orders()[0] }
    }
    fn config() -> ExecutionConfig {
        ExecutionConfig { spread: SpreadModel::FixedPercent(0.0), slippage: SlippageModel::FixedPercent(5.0), latency_ns: 0,
                          units: ExecutionUnits { price_tick: 1.0, quantity_lot: 1.0 }, ..ExecutionConfig::default() }
    }

    #[test]
    fn candle_partial_fills_respect_latency_and_fixed_five_percent_slippage() {
        let mut f = Fixture::new(ExecutionConfig { latency_ns: 5, ..config() }, 10, OrderKind::Market);
        f.candle(0, 10, 1000.0);
        assert_eq!(f.order().status, OrderStatus::Accepted);
        f.candle(10, 20, 1000.0);
        assert_eq!(f.order().filled_lots, 0); // activation after this bar opened
        f.candle(20, 30, 30.0);
        assert_eq!(f.order().status, OrderStatus::PartiallyFilled);
        assert_eq!(f.order().filled_lots, 3);
        assert_eq!(f.order().average_fill_ticks(), Some(105.0));
        f.candle(30, 40, 70.0);
        assert_eq!(f.order().status, OrderStatus::Filled);
        assert_eq!(f.order().filled_lots, 10);
    }

    #[test]
    fn next_open_uses_only_previous_volume() {
        let mut f = Fixture::new(ExecutionConfig {
            candle: CandleModel::PreviousVolumeAtOpen,
            liquidity: LiquidityModel::VolumeParticipation { percent: 50.0, missing_trade_lots: None },
            slippage: SlippageModel::None, ..config()
        }, 10, OrderKind::Market);
        f.candle(0, 10, 4.0);
        f.open(10, 100.0);
        assert_eq!(f.order().filled_lots, 2);
        assert_eq!(f.order().updated_ns, 10);
        assert_eq!(f.engine.market(0).unwrap().opening_price(0), Some((10, 100.0)));
        f.candle(10, 20, 1000.0);
        assert_eq!(f.order().filled_lots, 2);
        assert_eq!(f.order().average_fill_ticks(), Some(100.0));
        f.open(20, 110.0);
        assert_eq!(f.order().status, OrderStatus::Filled);
        assert_eq!(f.order().updated_ns, 20);
        assert_eq!(f.order().average_fill_ticks(), Some(108.0));
    }

    #[test]
    fn next_open_skips_opening_time_before_order_latency() {
        let mut f = Fixture::new(ExecutionConfig {
            candle: CandleModel::PreviousVolumeAtOpen, liquidity: LiquidityModel::FixedLots(10),
            slippage: SlippageModel::None, latency_ns: 1, ..config()
        }, 2, OrderKind::Market);
        f.candle(0, 10, 10.0);
        f.open(10, 100.0);
        assert_eq!(f.order().filled_lots, 0);
        f.candle(10, 20, 10.0);
        assert_eq!(f.order().filled_lots, 0);
        f.open(20, 120.0);
        assert_eq!(f.order().updated_ns, 20);
        assert_eq!(f.order().average_fill_ticks(), Some(120.0));
    }

    /// Closes are 100, so the 2% spread gives 101 to buy and 99 to sell.
    fn same_close(volume_percent: f64) -> ExecutionConfig {
        ExecutionConfig { candle: CandleModel::SameClose, spread: SpreadModel::FixedPercent(2.0), slippage: SlippageModel::None,
                          liquidity: LiquidityModel::VolumeParticipation { percent: volume_percent, missing_trade_lots: None }, ..config() }
    }
    fn order(slot: u32, side: Side, quantity_lots: u64, limit: Option<i64>) -> OrderRequest {
        OrderRequest { instrument: InstrumentId::new(0, slot), side, quantity_lots,
                       kind: limit.map_or(OrderKind::Market, |price_ticks| OrderKind::Limit { price_ticks }) }
    }

    #[test]
    fn same_close_fills_new_orders_at_the_close_they_were_decided_on() {
        use OrderStatus::{Accepted, Filled};
        let mut f = Fixture::scripted(same_close(100.0), vec![vec![
            order(0, Side::Buy, 4, None), order(0, Side::Buy, 2, Some(101)), order(0, Side::Buy, 1, Some(100)),
            order(0, Side::Sell, 4, None), order(0, Side::Sell, 2, Some(99)), order(0, Side::Sell, 1, Some(100)),
        ]], None);
        f.candle(0, 10, 1000.0);
        // The low of 99 and high of 101 came before the two orders at 100 existed.
        assert_eq!(f.orders(), [(4, 10, Filled), (2, 10, Filled), (0, 10, Accepted), (4, 10, Filled), (2, 10, Filled), (0, 10, Accepted)]);
        f.candle(10, 20, 1000.0);
        assert_eq!((f.orders()[2], f.orders()[5]), ((1, 20, Filled), (1, 20, Filled)));
        let prices = f.engine.orders().iter().map(|order| order.average_fill_ticks().unwrap()).collect::<Vec<_>>();
        assert_eq!(prices, [101.0, 101.0, 100.0, 99.0, 99.0, 100.0]);
    }

    #[test]
    fn new_and_waiting_orders_share_one_candles_volume() {
        use OrderStatus::{Accepted, Filled, PartiallyFilled};
        let mut f = Fixture::scripted(same_close(50.0), vec![
            vec![order(0, Side::Buy, 5, None), order(0, Side::Buy, 1, None)], vec![order(0, Side::Buy, 5, None)],
        ], None);
        f.candle(0, 10, 4.0); // 2 lots
        assert_eq!(f.orders(), [(2, 10, PartiallyFilled), (0, 10, Accepted)]);
        f.candle(10, 20, 10.0); // 5 lots, of which the waiting orders take 4
        assert_eq!(f.orders(), [(5, 20, Filled), (1, 20, Filled), (1, 20, PartiallyFilled)]);
        f.open(20, 100.0);
        assert_eq!(f.orders()[2], (1, 20, PartiallyFilled));
        f.candle(20, 30, 8.0);
        assert_eq!(f.orders()[2], (5, 30, Filled));
    }

    #[test]
    fn an_order_sent_in_answer_to_a_fill_waits_for_the_next_candle() {
        use OrderStatus::{Accepted, Filled};
        let mut f = Fixture::scripted(same_close(100.0), vec![vec![order(0, Side::Buy, 1, None)]], Some(order(0, Side::Sell, 1, None)));
        f.candle(0, 10, 1000.0);
        assert_eq!(f.orders(), [(1, 10, Filled), (0, 10, Accepted)]);
        f.candle(10, 20, 1000.0);
        assert_eq!(f.orders(), [(1, 10, Filled), (1, 20, Filled)]);
    }

    #[test]
    fn same_close_needs_a_candle_that_ends_now() {
        use OrderStatus::{Accepted, Filled};
        // The second instrument's last close is old, so its order waits.
        let mut f = Fixture::scripted(same_close(100.0), vec![vec![], vec![order(1, Side::Buy, 1, None)]], None);
        f.candles(0, 10, 1000.0, &[0, 1]);
        f.candles(10, 20, 1000.0, &[0]);
        assert_eq!(f.orders(), [(0, 20, Accepted)]);
        f.candles(20, 30, 1000.0, &[1]);
        assert_eq!(f.orders(), [(1, 30, Filled)]);
        // A trade is not a candle, even in the moment a candle ends.
        let mut f = Fixture::scripted(same_close(100.0), vec![vec![], vec![order(0, Side::Buy, 1, None)]], None);
        f.candle(0, 10, 1000.0);
        f.trade(10, 100.0, Some(5.0), None);
        assert_eq!(f.orders(), [(0, 10, Accepted)]);
        f.trade(11, 100.0, Some(5.0), None);
        assert_eq!(f.orders(), [(1, 11, Filled)]);
    }

    #[test]
    fn same_close_cancels_what_it_cannot_fill_at_once_and_refuses_latency() {
        let mut f = Fixture::scripted(ExecutionConfig { market_time_in_force: MarketTimeInForce::ImmediateOrCancel, ..same_close(50.0) },
            vec![vec![order(0, Side::Buy, 5, None), order(0, Side::Buy, 5, None), order(0, Side::Buy, 5, Some(101))]], None);
        f.candle(0, 10, 4.0);
        assert_eq!(f.orders(), [(2, 10, OrderStatus::Cancelled), (0, 10, OrderStatus::Cancelled), (0, 10, OrderStatus::Accepted)]);
        let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["BTC".into()]).unwrap()]).unwrap();
        assert!(ExecutionSimulator::new(&registry, ExecutionConfig { latency_ns: 1, ..same_close(50.0) }).is_err());
    }

    #[test]
    fn missing_tick_quantity_uses_explicit_fallback_and_independent_trade_state() {
        let mut f = Fixture::new(ExecutionConfig {
            liquidity: LiquidityModel::VolumeParticipation { percent: 50.0, missing_trade_lots: Some(6) }, ..config()
        }, 5, OrderKind::Market);
        f.trade(1, 100.0, None, None);
        f.trade(2, 100.0, None, None);
        assert_eq!(f.order().filled_lots, 3);
        assert_eq!(f.order().average_fill_ticks(), Some(105.0));
        assert!(f.engine.market(0).unwrap().bars().bar(0).is_none());
        assert_eq!(f.engine.market(0).unwrap().trades().trade(0).unwrap().price, 100.0);
        f.trade(3, 100.0, None, None);
        assert_eq!(f.order().status, OrderStatus::Filled);
    }

    #[test]
    fn resting_limit_respects_queue_ahead_and_aggressor_side() {
        let mut f = Fixture::new(ExecutionConfig {
            liquidity: LiquidityModel::FixedLots(4), resting_limit: RestingLimitModel::QueueAhead { lots: 2 },
            ..config()
        }, 4, OrderKind::Limit { price_ticks: 100 });
        f.trade(1, 101.0, Some(4.0), None);
        f.trade(2, 100.0, Some(4.0), Some(Side::Buy));
        assert_eq!(f.order().filled_lots, 0);
        f.trade(3, 100.0, Some(4.0), Some(Side::Sell));
        assert_eq!(f.order().filled_lots, 2);
        assert_eq!(f.order().average_fill_ticks(), Some(100.0));
        f.trade(4, 100.0, Some(4.0), Some(Side::Sell));
        assert_eq!(f.order().status, OrderStatus::Filled);
    }

    #[test]
    fn top_of_book_repeated_quotes_do_not_replenish_consumed_size() {
        let mut f = Fixture::new(ExecutionConfig { liquidity: LiquidityModel::TopOfBook, slippage: SlippageModel::None, ..config() }, 5, OrderKind::Market);
        f.quote(1, 3.0);
        f.quote(2, 3.0);
        assert_eq!(f.order().filled_lots, 3);
        f.quote(3, 3.0);
        assert_eq!(f.order().filled_lots, 3);
        f.quote(4, 5.0);
        assert_eq!(f.order().status, OrderStatus::Filled);
    }

    #[test]
    fn depth_walks_levels_and_ioc_cancels_unfilled_remainder() {
        let mut f = Fixture::new(ExecutionConfig {
            liquidity: LiquidityModel::Depth, slippage: SlippageModel::None,
            market_time_in_force: MarketTimeInForce::ImmediateOrCancel, ..config()
        }, 10, OrderKind::Market);
        let bids = [DepthLevel { price: 99.0, quantity: 10.0 }];
        let asks = [DepthLevel { price: 100.0, quantity: 4.0 }, DepthLevel { price: 101.0, quantity: 3.0 }];
        for time in 1..=2 {
            f.engine.process_depth_with_simulator(ID, time, &bids, &asks, &mut f.simulator).unwrap();
        }
        assert_eq!(f.order().status, OrderStatus::Cancelled);
        assert_eq!(f.order().filled_lots, 7);
        assert_eq!(f.order().filled_notional_ticks, 703);
        assert_eq!(f.order().remaining_lots(), 3);
    }

    #[test]
    fn depth_limit_never_executes_beyond_limit() {
        let mut f = Fixture::new(ExecutionConfig { liquidity: LiquidityModel::Depth, ..config() }, 5, OrderKind::Limit { price_ticks: 105 });
        let bids = [DepthLevel { price: 99.0, quantity: 10.0 }];
        let asks = [DepthLevel { price: 100.0, quantity: 2.0 }, DepthLevel { price: 101.0, quantity: 10.0 }];
        for time in 1..=2 {
            f.engine.process_depth_with_simulator(ID, time, &bids, &asks, &mut f.simulator).unwrap();
        }
        assert_eq!(f.order().status, OrderStatus::PartiallyFilled);
        assert_eq!(f.order().filled_lots, 2);
        assert_eq!(f.order().average_fill_ticks(), Some(105.0));
    }
}
