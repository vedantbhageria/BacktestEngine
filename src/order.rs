//! Per-strategy order lifecycle shared by historical simulation and live testing.
//! Quantities are integer lots and prices are integer exchange ticks.
//! Execution adapters supply normalized reports; this engine owns transitions.

use crate::market::{InstrumentId, MarketRegistry};
use crate::margin::PortfolioError;
use crate::portfolio::PortfolioEngine;
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OrderId(u64);

impl OrderId {
    pub fn value(self) -> u64 { self.0 }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side { Buy, Sell }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderKind {
    Market,
    Limit { price_ticks: i64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderRequest {
    pub instrument: InstrumentId,
    pub side: Side,
    pub quantity_lots: u64,
    pub kind: OrderKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStatus {
    Pending,
    Accepted,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected,
    Expired,
}

impl OrderStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Cancelled | Self::Rejected | Self::Expired)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectionReason { Invalid, Risk, InsufficientMargin, InsufficientCash, Venue, Other }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fill {
    pub quantity_lots: u64,
    pub price_ticks: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportKind {
    Accepted,
    Rejected(RejectionReason),
    Fill(Fill),
    Cancelled,
    CancelledForCash,
    CancelRejected(RejectionReason),
    Expired,
}

/// The adapter supplies a contiguous per-order sequence. Replaying the last
/// identical report is idempotent; missing or contradictory reports fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionReport {
    pub order_id: OrderId,
    pub sequence: u64,
    pub timestamp_ns: i64,
    pub kind: ReportKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderCommand {
    Submit { order_id: OrderId, timestamp_ns: i64, request: OrderRequest },
    Cancel { order_id: OrderId, timestamp_ns: i64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderRecord {
    pub id: OrderId,
    pub request: OrderRequest,
    pub status: OrderStatus,
    pub filled_lots: u64,
    pub filled_notional_ticks: i128,
    pub created_ns: i64,
    pub updated_ns: i64,
    pub cancel_pending: bool,
    pub rejection_reason: Option<RejectionReason>,
    last_report: Option<ExecutionReport>,
}

impl OrderRecord {
    pub fn remaining_lots(&self) -> u64 { self.request.quantity_lots - self.filled_lots }
    pub fn average_fill_ticks(&self) -> Option<f64> {
        (self.filled_lots != 0).then(|| self.filled_notional_ticks as f64 / self.filled_lots as f64)
    }
}

/// A normalized update can be consumed by portfolio, margin and dashboard code
/// in exactly the same form in either replay or live testing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderUpdate {
    pub report: ExecutionReport,
    pub order: OrderRecord,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderError {
    UnknownInstrument,
    UnknownOrder,
    InvalidQuantity,
    InvalidFillQuantity,
    NotionalOverflow,
    InvalidTransition,
    StaleReport,
    ConflictingReport,
    SequenceGap,
    OutOfOrder,
    IdExhausted,
    Portfolio(PortfolioError),
}

impl std::fmt::Display for OrderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for OrderError {}
impl From<PortfolioError> for OrderError { fn from(error: PortfolioError) -> Self { Self::Portfolio(error) } }

/// This state is owned exclusively by one central engine/strategy instance.
/// The index of a record is stable for the lifetime of the instance.
pub struct OrderEngine {
    market_sizes: Box<[usize]>,
    orders: Vec<OrderRecord>,
    commands: VecDeque<OrderCommand>,
}

impl OrderEngine {
    pub fn new(registry: &MarketRegistry) -> Self {
        Self {
            market_sizes: registry.markets().iter().map(|market| market.len()).collect(),
            orders: Vec::new(),
            commands: VecDeque::new(),
        }
    }

    /// Allow the caller to size the book and command queue ahead of a test.
    pub fn reserve(&mut self, orders: usize, commands: usize) {
        self.orders.reserve(orders);
        self.commands.reserve(commands);
    }

    pub fn orders(&self) -> &[OrderRecord] { &self.orders }
    pub fn order(&self, id: OrderId) -> Option<&OrderRecord> {
        self.orders.get(Self::index(id)?)
    }
    fn index(id: OrderId) -> Option<usize> { usize::try_from(id.0.checked_sub(1)?).ok() }

    pub fn submit(&mut self, timestamp_ns: i64, request: OrderRequest) -> Result<OrderId, OrderError> {
        if self.market_sizes.get(request.instrument.market as usize)
            .is_none_or(|&len| request.instrument.slot as usize >= len) {
            return Err(OrderError::UnknownInstrument);
        }
        if request.quantity_lots == 0 { return Err(OrderError::InvalidQuantity); }
        let id = OrderId(u64::try_from(self.orders.len()).ok().and_then(|len| len.checked_add(1)).ok_or(OrderError::IdExhausted)?);
        self.orders.push(OrderRecord {
            id, request, status: OrderStatus::Pending, filled_lots: 0, filled_notional_ticks: 0,
            created_ns: timestamp_ns, updated_ns: timestamp_ns, cancel_pending: false,
            rejection_reason: None, last_report: None,
        });
        self.commands.push_back(OrderCommand::Submit { order_id: id, timestamp_ns, request });
        Ok(id)
    }

    /// A cancel request leaves an order fillable until cancellation is confirmed.
    pub fn request_cancel(&mut self, timestamp_ns: i64, id: OrderId) -> Result<bool, OrderError> {
        let order = self.orders.get_mut(Self::index(id).ok_or(OrderError::UnknownOrder)?).ok_or(OrderError::UnknownOrder)?;
        if order.status.is_terminal() { return Err(OrderError::InvalidTransition); }
        if timestamp_ns < order.updated_ns { return Err(OrderError::OutOfOrder); }
        if order.cancel_pending { return Ok(false); }
        order.cancel_pending = true;
        order.updated_ns = timestamp_ns;
        self.commands.push_back(OrderCommand::Cancel { order_id: id, timestamp_ns });
        Ok(true)
    }

    pub fn drain_commands(&mut self) -> impl Iterator<Item = OrderCommand> + '_ { self.commands.drain(..) }
    pub fn next_command(&mut self) -> Option<OrderCommand> { self.commands.pop_front() }

    /// A simulated execution adapter supplies the result and uses the same
    /// report sequence and validation as an externally observed live report.
    pub(crate) fn simulated_report(&self, order_id: OrderId, timestamp_ns: i64, kind: ReportKind)
        -> Result<ExecutionReport, OrderError>
    {
        let order = self.order(order_id).ok_or(OrderError::UnknownOrder)?;
        let sequence = order.last_report.map_or(0, |report| report.sequence)
            .checked_add(1).ok_or(OrderError::IdExhausted)?;
        Ok(ExecutionReport { order_id, sequence, timestamp_ns, kind })
    }

    pub fn apply_report(&mut self, report: ExecutionReport) -> Result<Option<OrderUpdate>, OrderError> {
        self.apply_at(report, None)
    }

    pub(crate) fn apply_at(&mut self, report: ExecutionReport, clock_ns: Option<i64>) -> Result<Option<OrderUpdate>, OrderError> {
        let update = self.preview_at(report, clock_ns)?;
        if let Some(update) = update { self.commit_update(update); }
        Ok(update)
    }

    pub(crate) fn preview_at(&self, report: ExecutionReport, clock_ns: Option<i64>) -> Result<Option<OrderUpdate>, OrderError> {
        let index = Self::index(report.order_id).ok_or(OrderError::UnknownOrder)?;
        let previous = *self.orders.get(index).ok_or(OrderError::UnknownOrder)?;
        let sequence = previous.last_report.map_or(0, |last| last.sequence);
        if report.sequence < sequence { return Err(OrderError::StaleReport); }
        if report.sequence == sequence {
            return if previous.last_report == Some(report) { Ok(None) } else { Err(OrderError::ConflictingReport) };
        }
        if sequence.checked_add(1) != Some(report.sequence) { return Err(OrderError::SequenceGap); }
        if report.timestamp_ns < previous.updated_ns || clock_ns.is_some_and(|clock| report.timestamp_ns < clock) {
            return Err(OrderError::OutOfOrder);
        }
        if previous.status.is_terminal() { return Err(OrderError::InvalidTransition); }

        // Validate and construct the next state before committing anything.
        let mut next = previous;
        match report.kind {
            ReportKind::Accepted if previous.status == OrderStatus::Pending => next.status = OrderStatus::Accepted,
            ReportKind::Rejected(reason) if previous.status == OrderStatus::Pending => {
                next.status = OrderStatus::Rejected;
                next.rejection_reason = Some(reason);
            }
            ReportKind::Fill(fill) => {
                if fill.quantity_lots == 0 || fill.quantity_lots > previous.remaining_lots() {
                    return Err(OrderError::InvalidFillQuantity);
                }
                next.filled_lots += fill.quantity_lots;
                let notional = i128::from(fill.price_ticks) * i128::from(fill.quantity_lots);
                next.filled_notional_ticks = next.filled_notional_ticks.checked_add(notional).ok_or(OrderError::NotionalOverflow)?;
                next.status = if next.remaining_lots() == 0 { OrderStatus::Filled } else { OrderStatus::PartiallyFilled };
            }
            ReportKind::Cancelled => next.status = OrderStatus::Cancelled,
            ReportKind::CancelledForCash => {
                next.status = OrderStatus::Cancelled;
                next.rejection_reason = Some(RejectionReason::InsufficientCash);
            }
            ReportKind::Expired => next.status = OrderStatus::Expired,
            ReportKind::CancelRejected(_) if previous.cancel_pending => next.cancel_pending = false,
            _ => return Err(OrderError::InvalidTransition),
        }
        if next.status.is_terminal() { next.cancel_pending = false; }
        next.updated_ns = report.timestamp_ns;
        next.last_report = Some(report);
        Ok(Some(OrderUpdate { report, order: next }))
    }

    pub(crate) fn commit_update(&mut self, update: OrderUpdate) {
        let index = Self::index(update.order.id).expect("Validated order");
        self.orders[index] = update.order;
    }
}

/// Strategy-facing interface. The central event clock supplies timestamps and
/// execution status is returned separately via normalized reports.
pub struct OrderActions<'a> {
    engine: &'a mut OrderEngine,
    timestamp_ns: i64,
    portfolio: Option<&'a PortfolioEngine>,
}

impl<'a> OrderActions<'a> {
    pub(crate) fn new(engine: &'a mut OrderEngine, timestamp_ns: i64, portfolio: Option<&'a PortfolioEngine>) -> Self { Self { engine, timestamp_ns, portfolio } }
    pub fn submit(&mut self, request: OrderRequest) -> Result<OrderId, OrderError> { self.engine.submit(self.timestamp_ns, request) }
    pub fn cancel(&mut self, id: OrderId) -> Result<bool, OrderError> { self.engine.request_cancel(self.timestamp_ns, id) }
    pub fn order(&self, id: OrderId) -> Option<&OrderRecord> { self.engine.order(id) }
    pub fn orders(&self) -> &[OrderRecord] { self.engine.orders() }
    pub fn portfolio(&self) -> Option<&PortfolioEngine> { self.portfolio }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::MarketDefinition;

    fn engine() -> OrderEngine {
        let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["BTC".into()]).unwrap()]).unwrap();
        OrderEngine::new(&registry)
    }
    fn request() -> OrderRequest {
        OrderRequest { instrument: InstrumentId::new(0, 0), side: Side::Buy, quantity_lots: 10, kind: OrderKind::Limit { price_ticks: 101 } }
    }

    #[test]
    fn reports_are_idempotent_and_partial_fills_accumulate_exactly() {
        let mut engine = engine();
        let id = engine.submit(0, request()).unwrap();
        assert_eq!(engine.order(id).unwrap().status, OrderStatus::Pending);
        assert!(matches!(engine.drain_commands().next(), Some(OrderCommand::Submit { .. })));
        let accepted = ExecutionReport { order_id: id, sequence: 1, timestamp_ns: 1, kind: ReportKind::Accepted };
        assert_eq!(engine.apply_report(accepted).unwrap().unwrap().order.status, OrderStatus::Accepted);
        assert_eq!(engine.apply_report(accepted).unwrap(), None);
        let overfill = ExecutionReport { sequence: 2, timestamp_ns: 2, kind: ReportKind::Fill(Fill { quantity_lots: 11, price_ticks: 100 }), ..accepted };
        assert_eq!(engine.apply_report(overfill), Err(OrderError::InvalidFillQuantity));
        let partial = ExecutionReport { kind: ReportKind::Fill(Fill { quantity_lots: 4, price_ticks: 99 }), ..overfill };
        assert_eq!(engine.apply_report(partial).unwrap().unwrap().order.status, OrderStatus::PartiallyFilled);
        assert_eq!(engine.apply_report(partial).unwrap(), None);
        let filled = ExecutionReport { sequence: 3, timestamp_ns: 3, kind: ReportKind::Fill(Fill { quantity_lots: 6, price_ticks: 101 }), ..partial };
        let record = engine.apply_report(filled).unwrap().unwrap().order;
        assert_eq!(record.status, OrderStatus::Filled);
        assert_eq!(record.filled_lots, 10);
        assert_eq!(record.average_fill_ticks(), Some(100.2));
        assert_eq!(engine.apply_report(ExecutionReport { sequence: 4, ..filled }), Err(OrderError::InvalidTransition));
    }

    #[test]
    fn pending_cancel_accepts_fills_until_confirmed_and_rejections_are_terminal() {
        let mut engine = engine();
        let id = engine.submit(0, request()).unwrap();
        assert!(engine.request_cancel(1, id).unwrap());
        assert!(!engine.request_cancel(1, id).unwrap());
        let fill = ExecutionReport { order_id: id, sequence: 1, timestamp_ns: 2, kind: ReportKind::Fill(Fill { quantity_lots: 2, price_ticks: 100 }) };
        assert!(engine.apply_report(fill).unwrap().unwrap().order.cancel_pending);
        assert_eq!(engine.apply_report(ExecutionReport { sequence: 3, kind: ReportKind::Cancelled, ..fill }), Err(OrderError::SequenceGap));
        let cancelled = engine.apply_report(ExecutionReport { sequence: 2, kind: ReportKind::Cancelled, ..fill }).unwrap().unwrap().order;
        assert_eq!(cancelled.status, OrderStatus::Cancelled);
        assert_eq!(cancelled.remaining_lots(), 8);
        assert!(!cancelled.cancel_pending);
        let rejected = engine.submit(2, request()).unwrap();
        let report = ExecutionReport { order_id: rejected, sequence: 1, timestamp_ns: 3, kind: ReportKind::Rejected(RejectionReason::Risk) };
        assert_eq!(engine.apply_report(report).unwrap().unwrap().order.status, OrderStatus::Rejected);
    }
}
