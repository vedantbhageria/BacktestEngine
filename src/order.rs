//! Per-strategy order lifecycle shared by historical simulation and live testing.
//! Quantities are integer lots and prices are integer exchange ticks.
//! Execution adapters supply normalized reports; this engine owns transitions.

use crate::market::{InstrumentId, MarketRegistry};
use crate::margin::PortfolioError;
use crate::portfolio::PortfolioEngine;
use std::collections::VecDeque;
#[path = "order_archive.rs"]
mod archive;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RejectionReason {
    Invalid, Risk, InsufficientMargin, InsufficientCash, Venue, Other,
    /// Set by the risk engine. See `risk::RiskLimits`.
    OrderValueLimit, PositionValueLimit, DailyLossLimit,
}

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
    Archive(std::io::ErrorKind),
    Portfolio(PortfolioError),
}

impl std::fmt::Display for OrderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for OrderError {}
impl From<PortfolioError> for OrderError { fn from(error: PortfolioError) -> Self { Self::Portfolio(error) } }

/// This state is owned exclusively by one central engine/strategy instance.
/// Full history keeps stable indices. Compact mode keeps stable IDs only.
pub struct OrderEngine {
    market_sizes: Box<[usize]>,
    orders: Vec<OrderRecord>,
    archive: Option<Box<archive::Archive>>,
    submitted: usize,
    rejected: usize,
    commands: VecDeque<OrderCommand>,
}

impl OrderError {
    fn archive(e: std::io::Error) -> Self { Self::Archive(e.kind()) }
}

impl OrderEngine {
    /// Enable before submission. The new, exclusively owned file is removed on drop.
    pub fn enable_compact(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.configure_archive(path, false)
    }
    /// Use a bounded writer thread. Flush before accepting a replay result.
    pub fn enable_async_compact(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.configure_archive(path, true)
    }
    /// Async archive with generation-checked active slots. External IDs stay monotonic.
    pub fn enable_slot_orders(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.configure_archive(path, true)?;
        self.archive.as_mut().unwrap().active = archive::ActiveIndex::Slots(crate::active_slots::ActiveSlots::new());
        Ok(())
    }
    fn configure_archive(&mut self, path: &std::path::Path, background: bool) -> std::io::Result<()> {
        if self.submitted != 0 || self.archive.is_some() {
            return Err(std::io::Error::other("Choose storage once before submitting orders"));
        }
        self.archive = Some(Box::new(archive::Archive::create(path, background)?));
        self.orders = Vec::new();
        Ok(())
    }
    pub fn counts(&self) -> (usize, usize) { (self.submitted, self.rejected) }
    /// Every order sent so far except the first `count`, oldest first.
    pub(crate) fn sent_after(&self, count: usize) -> impl Iterator<Item = OrderId> + use<> {
        (count as u64 + 1..=self.submitted as u64).map(OrderId)
    }
    pub fn flush_archive(&self) -> Result<(), OrderError> {
        if let Some(a) = &self.archive { a.flush()?; }
        Ok(())
    }
    fn resident(&self, id: OrderId) -> Option<usize> {
        match &self.archive {
            Some(a) => a.active.get(id),
            None => Self::index(id).filter(|&i| i < self.orders.len()),
        }
    }
    /// Owned lookup including archived terminal records.
    pub fn lookup(&self, id: OrderId) -> Result<OrderRecord, OrderError> {
        if let Some(r) = self.order(id) { return Ok(*r); }
        if id.value() > self.submitted as u64 { return Err(OrderError::UnknownOrder); }
        self.archive.as_ref().ok_or(OrderError::UnknownOrder)?.read(id)
    }

    pub fn new(registry: &MarketRegistry) -> Self {
        Self {
            market_sizes: registry.markets().iter().map(|market| market.len()).collect(),
            orders: Vec::new(), archive: None, submitted: 0, rejected: 0,
            commands: VecDeque::new(),
        }
    }

    /// Allow the caller to size the book and command queue ahead of a test.
    pub fn reserve(&mut self, orders: usize, commands: usize) {
        if self.archive.is_none() { self.orders.reserve(orders); }
        self.commands.reserve(commands);
    }

    /// Full history by default. Compact mode returns only active orders in unspecified order.
    pub fn orders(&self) -> &[OrderRecord] { &self.orders }
    /// In compact mode borrows active orders and the latest terminal update. Use lookup for history.
    pub fn order(&self, id: OrderId) -> Option<&OrderRecord> {
        if let Some(index) = self.resident(id) { return self.orders.get(index); }
        self.archive.as_ref()?.last.as_ref().filter(|r| r.id == id)
    }
    fn index(id: OrderId) -> Option<usize> { usize::try_from(id.0.checked_sub(1)?).ok() }

    pub fn submit(&mut self, timestamp_ns: i64, request: OrderRequest) -> Result<OrderId, OrderError> {
        if self.market_sizes.get(request.instrument.market as usize)
            .is_none_or(|&len| request.instrument.slot as usize >= len) {
            return Err(OrderError::UnknownInstrument);
        }
        if request.quantity_lots == 0 { return Err(OrderError::InvalidQuantity); }
        let id = OrderId(u64::try_from(self.submitted).ok().and_then(|len| len.checked_add(1)).ok_or(OrderError::IdExhausted)?);
        self.submitted = self.submitted.checked_add(1).ok_or(OrderError::IdExhausted)?;
        if let Some(a) = &mut self.archive { a.active.set(id, self.orders.len()); }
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
        let Some(index) = self.resident(id) else {
            return Err(if id.value() <= self.submitted as u64 { OrderError::InvalidTransition } else { OrderError::UnknownOrder });
        };
        let order = &mut self.orders[index];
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
        let order = self.lookup(order_id)?;
        let sequence = order.last_report.map_or(0, |report| report.sequence)
            .checked_add(1).ok_or(OrderError::IdExhausted)?;
        Ok(ExecutionReport { order_id, sequence, timestamp_ns, kind })
    }

    pub fn apply_report(&mut self, report: ExecutionReport) -> Result<Option<OrderUpdate>, OrderError> {
        self.apply_at(report, None)
    }

    pub(crate) fn apply_at(&mut self, report: ExecutionReport, clock_ns: Option<i64>) -> Result<Option<OrderUpdate>, OrderError> {
        let update = self.preview_at(report, clock_ns)?;
        if let Some(update) = update { self.stage_update(&update)?; self.commit_update(update); }
        Ok(update)
    }

    pub(crate) fn preview_at(&self, report: ExecutionReport, clock_ns: Option<i64>) -> Result<Option<OrderUpdate>, OrderError> {
        let previous = self.lookup(report.order_id)?;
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

    // Stage before ledger mutation. Active records shadow staged bytes until commit.
    pub(crate) fn stage_update(&mut self, update: &OrderUpdate) -> Result<(), OrderError> {
        if update.order.status.is_terminal() {
            if let Some(a) = &mut self.archive { a.stage(update.order)?; }
        }
        Ok(())
    }

    pub(crate) fn commit_update(&mut self, update: OrderUpdate) {
        let index = self.resident(update.order.id).expect("Validated order");
        if update.order.status == OrderStatus::Rejected { self.rejected += 1; }
        if update.order.status.is_terminal() {
            if let Some(a) = &mut self.archive {
                a.active.remove(update.order.id);
                self.orders.swap_remove(index);
                if let Some(moved) = self.orders.get(index) {
                    a.active.set(moved.id, index);
                }
                a.last = Some(update.order);
                return;
            }
        }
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
    /// In compact mode borrows active orders and the latest terminal update. Use lookup for history.
    pub fn order(&self, id: OrderId) -> Option<&OrderRecord> { self.engine.order(id) }
    /// Full history by default. Compact mode returns only active orders in unspecified order.
    pub fn orders(&self) -> &[OrderRecord] { self.engine.orders() }
    pub fn lookup(&self, id: OrderId) -> Result<OrderRecord, OrderError> { self.engine.lookup(id) }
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

    #[test]
    fn compact_history_matches_full_after_reverse_completion_and_late_reports() {
        compare_history(OrderEngine::enable_compact);
    }

    #[test]
    fn background_history_matches_full_after_reverse_completion_and_late_reports() {
        compare_history(OrderEngine::enable_async_compact);
    }

    #[test]
    fn async_archive_preserves_every_report_across_batches_and_seeks() {
        check_batches(false);
    }

    #[test]
    fn slots_preserve_every_report_across_batches_and_seeks() {
        check_batches(true);
    }

    fn check_batches(slots: bool) {
        let path = std::env::temp_dir().join(format!("order-batches-{}-{}.bin", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let mut full = engine();
        let mut background = engine();
        if slots { background.enable_slot_orders(&path).unwrap(); }
        else { background.enable_async_compact(&path).unwrap(); }
        let mut ids = Vec::new();
        for _ in 0..5003 {
            let id = full.submit(1, request()).unwrap();
            assert_eq!(background.submit(1, request()), Ok(id));
            ids.push(id);
        }
        assert!(full.drain_commands().eq(background.drain_commands()));
        // Finish adjacent pairs out of order, with a partial fill before each cancellation.
        for (i, &id) in ids.chunks(2).flat_map(|pair| pair.iter().rev()).enumerate() {
            let partial = ExecutionReport { order_id: id, sequence: 1, timestamp_ns: 2 + i as i64,
                kind: ReportKind::Fill(Fill { quantity_lots: 3, price_ticks: 100 }) };
            let terminal = ExecutionReport { sequence: 2, kind: ReportKind::Cancelled, ..partial };
            for report in [partial, terminal] {
                let expected = full.apply_report(report).unwrap().unwrap();
                assert_eq!(background.apply_report(report), Ok(Some(expected)));
            }
            if i == 3500 {
                assert_eq!(background.lookup(ids[1023]), full.lookup(ids[1023]));
                assert_eq!(background.lookup(ids[1024]), full.lookup(ids[1024]));
            }
        }
        background.flush_archive().unwrap();
        assert!(background.orders().is_empty());
        for record in full.orders() {
            assert_eq!(background.lookup(record.id), Ok(*record));
        }
        drop(background);
        assert!(!path.exists());
    }

    #[test]
    fn slot_history_matches_full_after_reverse_completion_and_late_reports() {
        compare_history(OrderEngine::enable_slot_orders);
    }

    fn compare_history(enable: fn(&mut OrderEngine, &std::path::Path) -> std::io::Result<()>) {
        let path = std::env::temp_dir().join(format!("order-test-{}-{}.bin", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let mut full = engine();
        let mut compact = engine();
        enable(&mut compact, &path).unwrap();
        assert!(engine().enable_compact(&path).is_err());
        let kinds = [
            ReportKind::Cancelled, ReportKind::Expired, ReportKind::CancelledForCash,
            ReportKind::Fill(Fill { quantity_lots: 10, price_ticks: i64::MAX }),
            ReportKind::Rejected(RejectionReason::Risk), ReportKind::Rejected(RejectionReason::Invalid),
            ReportKind::Rejected(RejectionReason::Venue), ReportKind::Rejected(RejectionReason::InsufficientCash),
            ReportKind::Rejected(RejectionReason::InsufficientMargin), ReportKind::Rejected(RejectionReason::Other),
            ReportKind::Rejected(RejectionReason::OrderValueLimit), ReportKind::Rejected(RejectionReason::PositionValueLimit),
            ReportKind::Rejected(RejectionReason::DailyLossLimit),
        ];
        let mut ids = Vec::new();
        for i in 0..kinds.len() {
            let mut req = request();
            if i % 2 == 0 { req.side = Side::Sell; req.kind = OrderKind::Market; }
            let id = full.submit(0, req).unwrap();
            assert_eq!(compact.submit(0, req), Ok(id));
            ids.push(id);
        }
        assert!(full.enable_compact(&path).is_err());
        for i in [4, 9, 0, 12, 8, 1, 10, 7, 2, 6, 11, 3, 5] {
            let id = ids[i];
            if i == 0 {
                assert_eq!(full.request_cancel(1, id), compact.request_cancel(1, id));
                let partial = ExecutionReport { order_id: id, timestamp_ns: 2, sequence: 1,
                    kind: ReportKind::Fill(Fill { quantity_lots: 3, price_ticks: 100 }) };
                assert_eq!(full.apply_report(partial), compact.apply_report(partial));
            }
            let report = ExecutionReport { order_id: id, timestamp_ns: 3, sequence: if i == 0 { 2 } else { 1 }, kind: kinds[i] };
            assert_eq!(full.apply_report(report), compact.apply_report(report));
            assert_eq!(full.order(id), compact.order(id));
        }
        assert_eq!(compact.counts(), (13, 9));
        assert!(compact.orders().is_empty());
        // Read an older ID while a partial batch is still pending.
        assert_eq!(compact.lookup(ids[0]), full.lookup(ids[0]));
        compact.flush_archive().unwrap();
        for id in ids {
            let record = full.lookup(id).unwrap();
            assert_eq!(compact.lookup(id), Ok(record));
            let r = record.last_report.unwrap();
            for report in [r, ExecutionReport { timestamp_ns: 4, ..r }, ExecutionReport { sequence: 0, ..r },
                ExecutionReport { sequence: r.sequence + 1, ..r }, ExecutionReport { sequence: r.sequence + 2, ..r }] {
                assert_eq!(full.apply_report(report), compact.apply_report(report));
            }
            assert_eq!(full.request_cancel(4, id), compact.request_cancel(4, id));
        }
        assert_eq!(full.counts(), compact.counts());
        drop(compact);
        assert!(!path.exists());
    }
}
