//! Consumer-owned fixed-point portfolio accounting and collateral reservation.
//! Every strategy instance has its own position columns, accounts and margin engine.

use crate::margin::{AccountId, MarginEngine, MarginModel, MarginModelId, Money, PortfolioError, PortfolioMarginGroup, MarginChange, absolute, add, mul, rate_ceil, sub};
use crate::market::{InstrumentId, MarketRegistry};
use crate::order::{Fill, OrderId, OrderKind, OrderRequest, OrderStatus, OrderUpdate, ReportKind, Side};
use std::collections::{BTreeMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollateralMode { Cross, Isolated }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketBuyReference { AskOrMark, Mark }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CashShortfallPolicy { CancelRemainder, RetainRemainder }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CashCheckConfig {
    pub market_buy_reference: MarketBuyReference,
    pub max_quote_age_ns: Option<i64>,
    pub shortfall: CashShortfallPolicy,
}

impl Default for CashCheckConfig {
    fn default() -> Self {
        Self { market_buy_reference: MarketBuyReference::AskOrMark, max_quote_age_ns: None, shortfall: CashShortfallPolicy::CancelRemainder }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CashDecision { pub lots: u64, pub cancel_remainder: bool }

#[derive(Debug, Clone)]
pub struct CollateralAccount {
    pub name: String,
    pub currency: String,
    pub money_scale: Money,
    pub initial_cash: Money,
    pub mode: CollateralMode,
}

/// Tick/lot value is denominated in integer units of the collateral account.
/// For example, one price tick times one lot times the contract multiplier.
#[derive(Debug, Clone, Copy)]
pub struct InstrumentRisk {
    pub instrument: InstrumentId,
    pub account: AccountId,
    pub model: MarginModelId,
    pub price_tick: f64,
    pub tick_lot_value: Money,
    pub fee_bps: u32,
    pub market_order_buffer_bps: u32,
}

#[derive(Debug, Clone)]
pub struct PortfolioConfig {
    pub accounts: Vec<CollateralAccount>,
    pub models: Vec<MarginModel>,
    pub groups: Vec<PortfolioMarginGroup>,
    pub instruments: Vec<InstrumentRisk>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AccountBalance {
    pub cash: Money,
    pub spot_value: Money,
    pub derivative_unrealized: Money,
    pub realized_pnl: Money,
    pub fees: Money,
    pub used_initial: Money,
    pub used_maintenance: Money,
    pub reserved_margin: Money,
    pub reserved_cash: Money,
    pub reserved_fees: Money,
}

impl AccountBalance {
    pub fn collateral_equity(&self) -> Result<Money, PortfolioError> { add(self.cash, self.derivative_unrealized) }
    pub fn equity(&self) -> Result<Money, PortfolioError> { add(self.collateral_equity()?, self.spot_value) }
    pub fn available_cash(&self) -> Result<Money, PortfolioError> { sub(sub(self.cash, self.reserved_cash)?, self.reserved_fees) }
    pub fn available_margin(&self) -> Result<Money, PortfolioError> {
        sub(sub(add(self.available_cash()?, self.derivative_unrealized)?, self.used_initial)?, self.reserved_margin)
    }
    pub fn maintenance_breach(&self) -> Result<bool, PortfolioError> { Ok(self.collateral_equity()? < self.used_maintenance) }
}

/// Both the account and reporting currencies are in their own integer money
/// units; the caller provides the precise conversion ratio at valuation time.
#[derive(Debug, Clone, Copy)]
pub struct FxRate { pub numerator: Money, pub denominator: Money }

// The position schema is declared once so all fields retain the same slot
// ordering in the contiguous columns and in the borrowed/queryable record.
macro_rules! position_columns {
    ($($field:ident : $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct Position { $(pub $field: $ty),+ }
        struct PositionColumns { $($field: Vec<$ty>),+ }
        impl PositionColumns {
            fn new(len: usize) -> Self { Self { $($field: vec![<$ty>::default(); len]),+ } }
            #[inline]
            fn get(&self, slot: usize) -> Position { Position { $($field: self.$field[slot]),+ } }
            #[inline]
            fn set(&mut self, slot: usize, position: Position) { $(self.$field[slot] = position.$field;)+ }
        }
    }
}

position_columns! {
    quantity_lots: Money,
    entry_cost: Money,
    mark_ticks: i64,
    realized_pnl: Money,
    unrealized_pnl: Money,
    fees: Money,
    spot_value: Money,
    reserved_margin: Money,
    reserved_cash: Money,
    reserved_fees: Money,
    pending_buy_lots: Money,
    pending_sell_lots: Money,
}

impl Position {
    pub fn average_entry_ticks(self, tick_lot_value: Money) -> Option<f64> {
        (self.quantity_lots != 0).then(|| self.entry_cost as f64 / self.quantity_lots.unsigned_abs() as f64 / tick_lot_value as f64)
    }
}

struct MarketPortfolio {
    instruments: Vec<InstrumentRisk>,
    positions: PositionColumns,
    /// Ordered risk prices track the maximum of potentially competing pending
    /// orders. They change on order entry and terminal reports, not on ticks.
    prices: Vec<BTreeMap<i64, usize>>,
}

#[derive(Debug, Clone, Copy)]
struct Reservation {
    instrument: InstrumentId,
    side: Side,
    remaining: u64,
    risk_price: i64,
    cash_per_lot: Money,
    fee_per_lot: Money,
}

struct Account {
    config: CollateralAccount,
    balance: AccountBalance,
}

enum Reservations {
    Full(Vec<Option<Reservation>>),
    Active(std::collections::HashMap<usize, Reservation>),
    Slots(crate::active_slots::ActiveSlots<Reservation>),
}

impl Reservations {
    fn get(&self, index: usize) -> Option<Reservation> {
        match self {
            Self::Full(rows) => rows.get(index).copied().flatten(),
            Self::Active(rows) => rows.get(&index).copied(),
            Self::Slots(rows) => rows.get(index).copied(),
        }
    }
    fn set(&mut self, index: usize, value: Option<Reservation>) {
        match self {
            Self::Full(rows) => {
                if index >= rows.len() { rows.resize(index + 1, None); }
                rows[index] = value;
            }
            Self::Slots(rows) => {
                if let Some(row) = value { rows.set(index, row); } else { rows.remove(index); }
            }
            Self::Active(rows) => {
                if let Some(row) = value { rows.insert(index, row); } else { rows.remove(&index); }
            }
        }
    }
}

pub struct PortfolioEngine {
    markets: Vec<MarketPortfolio>,
    accounts: Vec<Account>,
    margin: MarginEngine,
    reservations: Reservations,
    cash_checks: CashCheckConfig,
}

struct Change {
    position: Position,
    balance: AccountBalance,
    margin: MarginChange,
}

impl PortfolioEngine {
    pub fn new(registry: &MarketRegistry, config: PortfolioConfig) -> Result<Self, PortfolioError> {
        Self::with_cash_checks(registry, config, CashCheckConfig::default())
    }

    pub fn with_cash_checks(registry: &MarketRegistry, config: PortfolioConfig, cash_checks: CashCheckConfig) -> Result<Self, PortfolioError> {
        if cash_checks.max_quote_age_ns.is_some_and(|age| age < 0) { return Err(PortfolioError::InvalidConfiguration); }
        let mut names = HashSet::new();
        if config.accounts.is_empty() || config.accounts.iter().any(|account| {
            account.name.is_empty() || account.currency.is_empty() || account.initial_cash < 0
                || account.money_scale <= 0 || !names.insert(account.name.as_str())
        }) { return Err(PortfolioError::InvalidConfiguration); }
        let margin = MarginEngine::new(config.models, config.groups, config.accounts.len())?;
        let mut slots: Vec<Vec<Option<InstrumentRisk>>> = registry.markets().iter().map(|market| vec![None; market.len()]).collect();
        let mut counts = vec![0_usize; config.accounts.len()];
        for risk in config.instruments {
            let slot = slots.get_mut(risk.instrument.market as usize).and_then(|market| market.get_mut(risk.instrument.slot as usize))
                .ok_or(PortfolioError::UnknownInstrument)?;
            if slot.is_some() || risk.account >= config.accounts.len() || !risk.price_tick.is_finite() || risk.price_tick <= 0.0
                || risk.tick_lot_value <= 0 || risk.fee_bps > 10_000 {
                return Err(PortfolioError::InvalidConfiguration);
            }
            margin.validate_account(risk.model, risk.account)?;
            *slot = Some(risk);
            counts[risk.account] += 1;
        }
        if slots.iter().flatten().any(Option::is_none) || config.accounts.iter().zip(counts).any(|(account, count)| {
            account.mode == CollateralMode::Isolated && count != 1
        }) { return Err(PortfolioError::InvalidConfiguration); }
        let markets = slots.into_iter().map(|market| {
            let len = market.len();
            MarketPortfolio {
                instruments: market.into_iter().map(Option::unwrap).collect(),
                positions: PositionColumns::new(len),
                prices: (0..len).map(|_| BTreeMap::new()).collect(),
            }
        }).collect();
        let accounts = config.accounts.into_iter().map(|config| Account {
            balance: AccountBalance { cash: config.initial_cash, ..AccountBalance::default() }, config,
        }).collect();
        Ok(Self { markets, accounts, margin, reservations: Reservations::Full(Vec::new()), cash_checks })
    }

    pub fn account_count(&self) -> usize { self.accounts.len() }
    pub fn account_config(&self, account: AccountId) -> Option<&CollateralAccount> { self.accounts.get(account).map(|account| &account.config) }
    pub fn account(&self, account: AccountId) -> Option<&AccountBalance> { self.accounts.get(account).map(|account| &account.balance) }
    pub fn instrument(&self, id: InstrumentId) -> Option<&InstrumentRisk> { self.markets.get(id.market as usize)?.instruments.get(id.slot as usize) }
    pub fn quantity_lots(&self, market: u32) -> Option<&[Money]> { Some(&self.markets.get(market as usize)?.positions.quantity_lots) }
    pub fn position(&self, id: InstrumentId) -> Option<Position> {
        self.instrument(id)?;
        Some(self.markets[id.market as usize].positions.get(id.slot as usize))
    }
    pub fn reserve_order_capacity(&mut self, capacity: usize) { if let Reservations::Full(rows) = &mut self.reservations { rows.reserve(capacity); } }
    pub(crate) fn slot_reservations(&mut self) {
        self.reservations = Reservations::Slots(crate::active_slots::ActiveSlots::new());
    }
    pub(crate) fn compact_reservations(&mut self) {
        self.reservations = Reservations::Active(Default::default());
    }
    pub fn cash_checks(&self) -> CashCheckConfig { self.cash_checks }

    pub fn aggregate_equity(&self, rates: &[FxRate]) -> Result<Money, PortfolioError> {
        if rates.len() != self.accounts.len() || rates.iter().any(|rate| rate.numerator <= 0 || rate.denominator <= 0) {
            return Err(PortfolioError::InvalidConfiguration);
        }
        self.accounts.iter().zip(rates).try_fold(0, |total, (account, rate)| {
            add(total, mul(account.balance.equity()?, rate.numerator)?.div_euclid(rate.denominator))
        })
    }

    fn is_spot(&self, risk: InstrumentRisk) -> bool { matches!(self.margin.model(risk.model), Some(MarginModel::CashSpot)) }

    /// Every market event updates only its own mark. Instruments with neither
    /// positions nor pending orders take the short path.
    #[inline]
    pub fn mark(&mut self, id: InstrumentId, price: f64) -> Result<(), PortfolioError> {
        let market = self.markets.get_mut(id.market as usize).ok_or(PortfolioError::UnknownInstrument)?;
        let slot = id.slot as usize;
        let risk = *market.instruments.get(slot).ok_or(PortfolioError::UnknownInstrument)?;
        let ticks = (price / risk.price_tick).round();
        if !ticks.is_finite() || ticks <= 0.0 || ticks >= i64::MAX as f64 { return Err(PortfolioError::InvalidPrice); }
        let ticks = ticks as i64;
        if market.positions.mark_ticks[slot] == ticks { return Ok(()); }
        if market.positions.quantity_lots[slot] == 0 && market.positions.pending_buy_lots[slot] == 0
            && market.positions.pending_sell_lots[slot] == 0 {
            market.positions.mark_ticks[slot] = ticks;
            return Ok(());
        }
        let old = market.positions.get(slot);
        let mut next = old;
        next.mark_ticks = ticks;
        let pending_price = market.prices[slot].last_key_value().map_or(0, |(&price, _)| price);
        let change = self.preview(risk, old, next, pending_price, 0)?;
        self.commit(risk, change);
        Ok(())
    }

    /// Reserve cash, inventory and the extra worst-case margin before exposing
    /// a command to an execution provider. A rejected request changes no ledger.
    pub fn reserve(&mut self, id: OrderId, request: OrderRequest) -> Result<(), PortfolioError> {
        self.reserve_with_quote(id, request, None, 0)
    }

    /// Quote age is evaluated against the central consumer's current clock.
    /// Cash limits reserve their actual maximum price; market buys estimate the
    /// initial cost from the observed ask, or the latest mark when unavailable.
    pub(crate) fn reserve_with_quote(&mut self, id: OrderId, request: OrderRequest, quote: Option<crate::market::Quote>, timestamp_ns: i64) -> Result<(), PortfolioError> {
        let index = Self::order_index(id)?;
        if self.reservations.get(index).is_some() { return Err(PortfolioError::InconsistentReport); }
        if request.quantity_lots == 0 { return Err(PortfolioError::InvalidQuantity); }
        let risk = *self.instrument(request.instrument).ok_or(PortfolioError::UnknownInstrument)?;
        let old = self.position(request.instrument).unwrap();
        if old.mark_ticks <= 0 { return Err(PortfolioError::MissingMark); }
        let spot = self.is_spot(risk);
        let mut reference = old.mark_ticks;
        if spot && request.side == Side::Buy && request.kind == OrderKind::Market
            && self.cash_checks.market_buy_reference == MarketBuyReference::AskOrMark
            && let Some(quote) = quote.filter(|quote| quote.timestamp_ns <= timestamp_ns
                && self.cash_checks.max_quote_age_ns.is_none_or(|age| timestamp_ns.saturating_sub(quote.timestamp_ns) <= age))
        {
            let ticks = (quote.ask / risk.price_tick).ceil();
            if !ticks.is_finite() || ticks <= 0.0 || ticks >= i64::MAX as f64 { return Err(PortfolioError::InvalidPrice); }
            reference = ticks as i64;
        }
        let buffered = add(Money::from(reference), rate_ceil(Money::from(reference), risk.market_order_buffer_bps)?)?;
        let limit = match request.kind {
            OrderKind::Limit { price_ticks } if price_ticks > 0 => Money::from(price_ticks),
            OrderKind::Limit { .. } => return Err(PortfolioError::InvalidPrice),
            OrderKind::Market => 0,
        };
        let price = if spot && request.side == Side::Buy && limit != 0 { limit } else { buffered.max(limit) };
        let risk_price = i64::try_from(price).map_err(|_| PortfolioError::ArithmeticOverflow)?;
        let quantity = Money::from(request.quantity_lots);
        let per_lot = mul(Money::from(risk_price), risk.tick_lot_value)?;
        let cash_per_lot = if spot && request.side == Side::Buy { per_lot } else { 0 };
        let fee_per_lot = if spot && request.side == Side::Sell { 0 } else { rate_ceil(per_lot, risk.fee_bps)? };
        let mut next = old;
        match request.side {
            Side::Buy => next.pending_buy_lots = add(next.pending_buy_lots, quantity)?,
            Side::Sell => {
                next.pending_sell_lots = add(next.pending_sell_lots, quantity)?;
                if spot && next.pending_sell_lots > old.quantity_lots { return Err(PortfolioError::InsufficientPosition); }
            }
        }
        next.reserved_cash = add(next.reserved_cash, mul(cash_per_lot, quantity)?)?;
        next.reserved_fees = add(next.reserved_fees, mul(fee_per_lot, quantity)?)?;
        let prices = &self.markets[request.instrument.market as usize].prices[request.instrument.slot as usize];
        let maximum = prices.last_key_value().map_or(risk_price, |(&price, _)| price.max(risk_price));
        let change = self.preview(risk, old, next, maximum, 0)?;
        if spot && request.side == Side::Buy && change.balance.available_cash()? < 0 { return Err(PortfolioError::InsufficientCash); }
        let reduces_position = match request.side {
            Side::Buy => old.quantity_lots < 0 && next.pending_buy_lots <= absolute(old.quantity_lots)?,
            Side::Sell => old.quantity_lots > 0 && next.pending_sell_lots <= old.quantity_lots,
        };
        if change.balance.available_margin()? < 0
            && !(reduces_position && change.position.reserved_margin <= old.reserved_margin) {
            return Err(PortfolioError::InsufficientMargin);
        }
        self.commit(risk, change);
        *self.markets[request.instrument.market as usize].prices[request.instrument.slot as usize].entry(risk_price).or_insert(0) += 1;
        self.reservations.set(index, Some(Reservation {
            instrument: request.instrument, side: request.side, remaining: request.quantity_lots, risk_price, cash_per_lot, fee_per_lot,
        }));
        Ok(())
    }

    /// Check each proposed simulated spot-buy fill against the actual execution
    /// cost, current free cash and margin, protecting other orders' reservations.
    /// When cancellation is configured, the remaining reservation may fund a
    /// smaller fill and the unaffordable remainder is cancelled immediately.
    pub(crate) fn affordable_fill(&self, id: OrderId, price_ticks: i64, proposed: u64) -> Result<CashDecision, PortfolioError> {
        let reservation = self.reservations.get(Self::order_index(id)?).ok_or(PortfolioError::UnknownReservation)?;
        if proposed == 0 || proposed > reservation.remaining || price_ticks <= 0 { return Err(PortfolioError::InconsistentReport); }
        if reservation.cash_per_lot == 0 {
            return Ok(CashDecision { lots: proposed, cancel_remainder: false });
        }
        let risk = *self.instrument(reservation.instrument).ok_or(PortfolioError::UnknownInstrument)?;
        let balance = &self.accounts[risk.account].balance;
        let free = balance.available_cash()?.min(balance.available_margin()?);
        let reserved_per_lot = add(reservation.cash_per_lot, reservation.fee_per_lot)?;
        let price_per_lot = mul(Money::from(price_ticks), risk.tick_lot_value)?;
        let cost = |qty: u64| -> Result<Money, PortfolioError> {
            let notional = mul(price_per_lot, Money::from(qty))?;
            add(notional, rate_ceil(notional, risk.fee_bps)?)
        };
        let preserves = |qty: u64| -> Result<bool, PortfolioError> {
            Ok(cost(qty)? <= add(free, mul(reserved_per_lot, Money::from(qty))?)?)
        };
        if preserves(proposed)? {
            return Ok(CashDecision { lots: proposed, cancel_remainder: false });
        }
        match self.cash_checks.shortfall {
            CashShortfallPolicy::CancelRemainder => {
                let available = add(free, mul(reserved_per_lot, Money::from(reservation.remaining))?)?.max(0);
                let affordable = maximum_affordable(proposed, |qty| Ok(cost(qty)? <= available))?;
                Ok(CashDecision { lots: affordable, cancel_remainder: affordable < reservation.remaining })
            }
            CashShortfallPolicy::RetainRemainder => {
                // If this execution costs less than reserved per lot, a smaller
                // fill cannot repair a deficit that even the full fill cannot.
                let per_lot = add(price_per_lot, rate_ceil(price_per_lot, risk.fee_bps)?)?;
                let affordable = if free < 0 || per_lot <= reserved_per_lot { 0 }
                    else { maximum_affordable(proposed, preserves)? };
                Ok(CashDecision { lots: affordable, cancel_remainder: false })
            }
        }
    }

    fn order_index(id: OrderId) -> Result<usize, PortfolioError> {
        id.value().checked_sub(1).and_then(|index| usize::try_from(index).ok()).ok_or(PortfolioError::UnknownReservation)
    }

    /// Called once for a validated order-engine transition, before the order
    /// record commits. Rejections without a reservation are risk-gate rejections.
    pub(crate) fn apply_update(&mut self, update: &OrderUpdate) -> Result<(), PortfolioError> {
        let index = Self::order_index(update.order.id)?;
        let reservation = self.reservations.get(index);
        let Some(mut reservation) = reservation else {
            if update.order.status == OrderStatus::Rejected { return Ok(()); }
            return Err(PortfolioError::UnknownReservation);
        };
        if reservation.instrument != update.order.request.instrument || reservation.side != update.order.request.side {
            return Err(PortfolioError::InconsistentReport);
        }
        let risk = *self.instrument(reservation.instrument).ok_or(PortfolioError::UnknownInstrument)?;
        let spot = self.is_spot(risk);
        let old = self.position(reservation.instrument).unwrap();
        let mut next = old;
        let (cash_change, released) = if let ReportKind::Fill(fill) = update.report.kind {
            if fill.quantity_lots == 0 || fill.quantity_lots > reservation.remaining || fill.price_ticks <= 0 {
                return Err(PortfolioError::InconsistentReport);
            }
            (apply_fill(&mut next, risk, spot, reservation.side, fill)?, fill.quantity_lots)
        } else if update.order.status.is_terminal() {
            (0, reservation.remaining)
        } else { return Ok(()); };
        reservation.remaining = reservation.remaining.checked_sub(released).ok_or(PortfolioError::InconsistentReport)?;
        if !update.order.status.is_terminal() && reservation.remaining != update.order.remaining_lots() {
            return Err(PortfolioError::InconsistentReport);
        }
        let quantity = Money::from(released);
        match reservation.side {
            Side::Buy => next.pending_buy_lots = sub(next.pending_buy_lots, quantity)?,
            Side::Sell => next.pending_sell_lots = sub(next.pending_sell_lots, quantity)?,
        }
        next.reserved_cash = sub(next.reserved_cash, mul(reservation.cash_per_lot, quantity)?)?;
        next.reserved_fees = sub(next.reserved_fees, mul(reservation.fee_per_lot, quantity)?)?;
        let terminal = update.order.status.is_terminal();
        let prices = &self.markets[reservation.instrument.market as usize].prices[reservation.instrument.slot as usize];
        let pending_price = match prices.last_key_value() {
            Some((&price, &count)) if terminal && price == reservation.risk_price && count == 1 => {
                prices.range(..price).next_back().map_or(0, |(&price, _)| price)
            }
            Some((&price, _)) => price,
            None => return Err(PortfolioError::InconsistentReport),
        };
        let change = self.preview(risk, old, next, pending_price, cash_change)?;
        self.commit(risk, change);
        if terminal {
            let prices = &mut self.markets[reservation.instrument.market as usize].prices[reservation.instrument.slot as usize];
            let count = prices.get_mut(&reservation.risk_price).expect("Reserved order risk price");
            *count -= 1;
            if *count == 0 { prices.remove(&reservation.risk_price); }
            self.reservations.set(index, None);
        } else {
            self.reservations.set(index, Some(reservation));
        }
        Ok(())
    }

    fn preview(&self, risk: InstrumentRisk, old: Position, mut next: Position, pending_price: i64, cash_change: Money)
        -> Result<Change, PortfolioError>
    {
        let old_notional = marked_notional(old, risk.tick_lot_value)?;
        let new_notional = marked_notional(next, risk.tick_lot_value)?;
        let marked_value = absolute(new_notional)?;
        next.unrealized_pnl = if next.quantity_lots >= 0 { sub(marked_value, next.entry_cost)? } else { sub(next.entry_cost, marked_value)? };
        let spot = self.is_spot(risk);
        next.spot_value = if spot { marked_value } else { 0 };
        next.reserved_margin = self.margin.pending(risk.model, next.quantity_lots, next.pending_buy_lots, next.pending_sell_lots,
                                                    Money::from(next.mark_ticks), Money::from(pending_price), risk.tick_lot_value)?;
        let margin = self.margin.preview(risk.model, old_notional, new_notional)?;
        let mut balance = self.accounts[risk.account].balance;
        balance.cash = add(balance.cash, cash_change)?;
        balance.spot_value = add(balance.spot_value, sub(next.spot_value, old.spot_value)?)?;
        if !spot { balance.derivative_unrealized = add(balance.derivative_unrealized, sub(next.unrealized_pnl, old.unrealized_pnl)?)?; }
        balance.realized_pnl = add(balance.realized_pnl, sub(next.realized_pnl, old.realized_pnl)?)?;
        balance.fees = add(balance.fees, sub(next.fees, old.fees)?)?;
        balance.used_initial = add(balance.used_initial, margin.initial_delta)?;
        balance.used_maintenance = add(balance.used_maintenance, margin.maintenance_delta)?;
        balance.reserved_margin = add(balance.reserved_margin, sub(next.reserved_margin, old.reserved_margin)?)?;
        balance.reserved_cash = add(balance.reserved_cash, sub(next.reserved_cash, old.reserved_cash)?)?;
        balance.reserved_fees = add(balance.reserved_fees, sub(next.reserved_fees, old.reserved_fees)?)?;
        // Check the derived account totals before committing, including cases
        // where a genuine fill moves the account below margin requirements.
        balance.equity()?;
        balance.available_margin()?;
        Ok(Change { position: next, balance, margin })
    }

    fn commit(&mut self, risk: InstrumentRisk, change: Change) {
        self.markets[risk.instrument.market as usize].positions.set(risk.instrument.slot as usize, change.position);
        self.accounts[risk.account].balance = change.balance;
        self.margin.commit(change.margin);
    }
}

fn maximum_affordable(maximum: u64, allowed: impl Fn(u64) -> Result<bool, PortfolioError>) -> Result<u64, PortfolioError> {
    let mut low = 0;
    let mut high = maximum;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if allowed(mid)? { low = mid; } else { high = mid - 1; }
    }
    Ok(low)
}

fn marked_notional(position: Position, tick_lot_value: Money) -> Result<Money, PortfolioError> {
    mul(mul(position.quantity_lots, Money::from(position.mark_ticks))?, tick_lot_value)
}

/// Divide cost proportionally while carrying the integer remainder in the
/// remaining position. Closing the final lot realizes the exact cost basis.
fn proportional_cost(cost: Money, closing: Money, quantity: Money) -> Result<Money, PortfolioError> {
    if closing == quantity { return Ok(cost); }
    add(mul(cost / quantity, closing)?, mul(cost % quantity, closing)? / quantity)
}

fn apply_fill(position: &mut Position, risk: InstrumentRisk, spot: bool, side: Side, fill: Fill) -> Result<Money, PortfolioError> {
    let quantity = Money::from(fill.quantity_lots);
    let per_lot = mul(Money::from(fill.price_ticks), risk.tick_lot_value)?;
    let notional = mul(per_lot, quantity)?;
    let fee = rate_ceil(notional, risk.fee_bps)?;
    let signed = if side == Side::Buy { quantity } else { -quantity };
    let previous = position.quantity_lots;
    let new_quantity = add(previous, signed)?;
    if spot && new_quantity < 0 { return Err(PortfolioError::InsufficientPosition); }
    let mut realized = 0;
    if previous == 0 || previous.signum() == signed.signum() {
        position.entry_cost = add(position.entry_cost, notional)?;
    } else {
        let previous_lots = absolute(previous)?;
        let closing = quantity.min(previous_lots);
        let cost = proportional_cost(position.entry_cost, closing, previous_lots)?;
        realized = if previous > 0 { sub(mul(per_lot, closing)?, cost)? } else { sub(cost, mul(per_lot, closing)?)? };
        position.entry_cost = add(sub(position.entry_cost, cost)?, mul(per_lot, sub(quantity, closing)?)?)?;
    }
    position.quantity_lots = new_quantity;
    position.realized_pnl = add(position.realized_pnl, realized)?;
    position.fees = add(position.fees, fee)?;
    let cash = if spot {
        if side == Side::Buy { -notional } else { notional }
    } else { realized };
    sub(cash, fee)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::margin::MarginTier;
    use crate::market::MarketDefinition;
    use crate::order::{ExecutionReport, OrderEngine, ReportKind};

    const A: InstrumentId = InstrumentId::new(0, 0);
    const B: InstrumentId = InstrumentId::new(0, 1);

    fn account(name: &str, cash: Money, mode: CollateralMode) -> CollateralAccount {
        CollateralAccount { name: name.into(), currency: "TEST".into(), money_scale: 1, initial_cash: cash, mode }
    }
    fn risk(instrument: InstrumentId, account: usize, model: usize) -> InstrumentRisk {
        InstrumentRisk { instrument, account, model, price_tick: 1.0, tick_lot_value: 1, fee_bps: 0, market_order_buffer_bps: 0 }
    }
    fn fixture(accounts: Vec<CollateralAccount>, models: Vec<MarginModel>, groups: Vec<PortfolioMarginGroup>, instruments: Vec<InstrumentRisk>)
        -> (PortfolioEngine, OrderEngine)
    {
        let registry = MarketRegistry::new(vec![MarketDefinition::new("test", (0..instruments.len()).map(|i| format!("I{i}")).collect()).unwrap()]).unwrap();
        let portfolio = PortfolioEngine::new(&registry, PortfolioConfig { accounts, models, groups, instruments }).unwrap();
        (portfolio, OrderEngine::new(&registry))
    }
    fn submit(portfolio: &mut PortfolioEngine, engine: &mut OrderEngine, instrument: InstrumentId, side: Side, qty: u64)
        -> Result<OrderId, PortfolioError>
    {
        let request = OrderRequest { instrument, side, quantity_lots: qty, kind: OrderKind::Market };
        let id = engine.submit(0, request).unwrap();
        portfolio.reserve(id, request)?;
        Ok(id)
    }
    fn report(portfolio: &mut PortfolioEngine, engine: &mut OrderEngine, id: OrderId, sequence: u64, kind: ReportKind) {
        let event = ExecutionReport { order_id: id, sequence, timestamp_ns: sequence as i64, kind };
        if let Some(update) = engine.preview_at(event, None).unwrap() {
            portfolio.apply_update(&update).unwrap();
            engine.commit_update(update);
        }
    }
    fn fill(portfolio: &mut PortfolioEngine, engine: &mut OrderEngine, id: OrderId, sequence: u64, qty: u64, price: i64) {
        report(portfolio, engine, id, sequence, ReportKind::Fill(Fill { quantity_lots: qty, price_ticks: price }));
    }

    #[test]
    fn slot_reservations_match_full_through_overlapping_generations() {
        let setup = || fixture(vec![account("spot", 10_000_000, CollateralMode::Cross)],
            vec![MarginModel::CashSpot], vec![], vec![InstrumentRisk { fee_bps: 10, ..risk(A, 0, 0) }]);
        let (mut full, mut reference) = setup();
        let (mut slots, mut candidate) = setup();
        slots.slot_reservations();
        let path = std::env::temp_dir().join(format!("slot-reservations-{}-{}.bin", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        candidate.enable_slot_orders(&path).unwrap();
        full.mark(A, 100.0).unwrap();
        slots.mark(A, 100.0).unwrap();
        let mut ids = Vec::new();
        for i in 0..1024 {
            let qty = 3 + i % 9;
            let id = submit(&mut full, &mut reference, A, Side::Buy, qty).unwrap();
            assert_eq!(submit(&mut slots, &mut candidate, A, Side::Buy, qty), Ok(id));
            ids.push(id);
        }
        // A coprime stride visits every slot exactly once and crosses generations.
        for i in 0..1024 {
            let id = ids[(i * 257) % ids.len()];
            assert_eq!(slots.affordable_fill(id, 101, 2), full.affordable_fill(id, 101, 2));
            for (sequence, kind) in [(1, ReportKind::Fill(Fill { quantity_lots: 2, price_ticks: 101 })),
                                     (2, ReportKind::Cancelled)] {
                let event = ExecutionReport { order_id: id, sequence, timestamp_ns: i as i64, kind };
                let expected = reference.preview_at(event, None).unwrap().unwrap();
                let actual = candidate.preview_at(event, None).unwrap().unwrap();
                assert_eq!(actual, expected);
                candidate.stage_update(&actual).unwrap();
                slots.apply_update(&actual).unwrap();
                full.apply_update(&expected).unwrap();
                candidate.commit_update(actual);
                reference.commit_update(expected);
                assert_eq!(slots.account(0), full.account(0));
                assert_eq!(slots.position(A), full.position(A));
            }
            assert_eq!(slots.affordable_fill(id, 101, 1), Err(PortfolioError::UnknownReservation));
        }
        candidate.flush_archive().unwrap();
        assert!(candidate.orders().is_empty());
        assert_eq!(slots.account(0).unwrap().reserved_cash, 0);
        assert_eq!(slots.account(0).unwrap().reserved_fees, 0);
    }

    #[test]
    fn cash_spot_reserves_funds_and_inventory_and_releases_partial_remainder() {
        let (mut portfolio, mut engine) = fixture(vec![account("spot", 1000, CollateralMode::Cross)], vec![MarginModel::CashSpot], vec![], vec![risk(A, 0, 0)]);
        portfolio.mark(A, 100.0).unwrap();
        let buy = submit(&mut portfolio, &mut engine, A, Side::Buy, 8).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_cash, 800);
        assert_eq!(submit(&mut portfolio, &mut engine, A, Side::Buy, 3), Err(PortfolioError::InsufficientCash));
        assert_eq!(submit(&mut portfolio, &mut engine, A, Side::Sell, 1), Err(PortfolioError::InsufficientPosition));
        fill(&mut portfolio, &mut engine, buy, 1, 4, 100);
        assert_eq!(portfolio.account(0).unwrap().cash, 600);
        assert_eq!(portfolio.account(0).unwrap().reserved_cash, 400);
        report(&mut portfolio, &mut engine, buy, 2, ReportKind::Cancelled);
        assert_eq!(portfolio.account(0).unwrap().reserved_cash, 0);
        let sell = submit(&mut portfolio, &mut engine, A, Side::Sell, 4).unwrap();
        assert_eq!(submit(&mut portfolio, &mut engine, A, Side::Sell, 1), Err(PortfolioError::InsufficientPosition));
        portfolio.mark(A, 120.0).unwrap();
        fill(&mut portfolio, &mut engine, sell, 1, 4, 120);
        assert_eq!(portfolio.position(A).unwrap().quantity_lots, 0);
        assert_eq!(portfolio.account(0).unwrap().cash, 1080);
        assert_eq!(portfolio.account(0).unwrap().realized_pnl, 80);
        assert_eq!(portfolio.account(0).unwrap().equity().unwrap(), 1080);
    }

    #[test]
    fn fixed_margin_revalues_and_releases_reservations_in_either_fill_order() {
        let (mut portfolio, mut engine) = fixture(vec![account("cross", 1000, CollateralMode::Cross)],
            vec![MarginModel::Fixed { initial_bps: 1000, maintenance_bps: 500 }], vec![], vec![risk(A, 0, 0)]);
        portfolio.mark(A, 100.0).unwrap();
        let buy = submit(&mut portfolio, &mut engine, A, Side::Buy, 10).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 100);
        fill(&mut portfolio, &mut engine, buy, 1, 10, 100);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 100);
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 0);
        let reduce = submit(&mut portfolio, &mut engine, A, Side::Sell, 10).unwrap();
        let reverse = submit(&mut portfolio, &mut engine, A, Side::Sell, 10).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 0); // possible -10 or +10 covered by current margin
        portfolio.mark(A, 120.0).unwrap();
        assert_eq!(portfolio.account(0).unwrap().derivative_unrealized, 200);
        fill(&mut portfolio, &mut engine, reverse, 1, 10, 120);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 0);
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 120);
        fill(&mut portfolio, &mut engine, reduce, 1, 10, 120);
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 0);
        assert_eq!(portfolio.account(0).unwrap().cash, 1200);
        assert_eq!(portfolio.position(A).unwrap().quantity_lots, -10);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 120);
        assert_eq!(portfolio.account(0).unwrap().used_maintenance, 60);
        portfolio.mark(A, 300.0).unwrap();
        assert!(portfolio.account(0).unwrap().maintenance_breach().unwrap());
    }

    #[test]
    fn tiered_cross_and_isolated_collateral_are_independent() {
        let model = MarginModel::Tiered { tiers: vec![
            MarginTier { upper_notional: Some(1000), initial_bps: 1000, maintenance_bps: 500 },
            MarginTier { upper_notional: None, initial_bps: 2000, maintenance_bps: 1000 },
        ] };
        let (mut portfolio, mut engine) = fixture(vec![
            account("cross", 250, CollateralMode::Cross), account("isolated", 50, CollateralMode::Isolated),
        ], vec![model], vec![], vec![risk(A, 0, 0), risk(B, 1, 0)]);
        portfolio.mark(A, 100.0).unwrap();
        portfolio.mark(B, 100.0).unwrap();
        let order = submit(&mut portfolio, &mut engine, A, Side::Buy, 15).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 200);
        assert_eq!(submit(&mut portfolio, &mut engine, B, Side::Buy, 6), Err(PortfolioError::InsufficientMargin));
        fill(&mut portfolio, &mut engine, order, 1, 15, 100);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 200);
        assert_eq!(portfolio.account(0).unwrap().used_maintenance, 100);
        assert_eq!(portfolio.aggregate_equity(&[FxRate { numerator: 2, denominator: 1 }, FxRate { numerator: 1, denominator: 1 }]).unwrap(), 550);
    }

    #[test]
    fn portfolio_scenario_offsets_are_incremental_and_pending_hedges_reserve_conservatively() {
        let model = MarginModel::Portfolio { group: 0, initial_shocks_bps: vec![-2000, 2000], maintenance_shocks_bps: vec![-1000, 1000],
            initial_floor_bps: 100, maintenance_floor_bps: 50 };
        let (mut portfolio, mut engine) = fixture(vec![account("portfolio", 1000, CollateralMode::Cross)],
            vec![model], vec![PortfolioMarginGroup { account: 0, scenarios: 2 }], vec![risk(A, 0, 0), risk(B, 0, 0)]);
        portfolio.mark(A, 100.0).unwrap();
        portfolio.mark(B, 100.0).unwrap();
        let buy = submit(&mut portfolio, &mut engine, A, Side::Buy, 10).unwrap();
        fill(&mut portfolio, &mut engine, buy, 1, 10, 100);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 200);
        let hedge = submit(&mut portfolio, &mut engine, B, Side::Sell, 10).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 200);
        fill(&mut portfolio, &mut engine, hedge, 1, 10, 100);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 20);
        assert_eq!(portfolio.account(0).unwrap().used_maintenance, 10);
        portfolio.mark(A, 150.0).unwrap();
        assert_eq!(portfolio.account(0).unwrap().used_initial, 100);
        let close_hedge = submit(&mut portfolio, &mut engine, B, Side::Buy, 10).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_margin, 200);
        fill(&mut portfolio, &mut engine, close_hedge, 1, 10, 100);
        assert_eq!(portfolio.account(0).unwrap().used_initial, 300);
        assert_eq!(portfolio.account(0).unwrap().used_maintenance, 150);
    }

    #[test]
    fn position_reversal_fees_and_integer_cost_basis_do_not_double_count() {
        let mut instrument = risk(A, 0, 0);
        instrument.fee_bps = 100;
        let (mut portfolio, mut engine) = fixture(vec![account("cross", 10000, CollateralMode::Cross)], 
            vec![MarginModel::Fixed { initial_bps: 1000, maintenance_bps: 500 }], vec![], vec![instrument]);
        portfolio.mark(A, 100.0).unwrap();
        let buy = submit(&mut portfolio, &mut engine, A, Side::Buy, 3).unwrap();
        fill(&mut portfolio, &mut engine, buy, 1, 2, 100);
        fill(&mut portfolio, &mut engine, buy, 2, 1, 101);
        let sell = submit(&mut portfolio, &mut engine, A, Side::Sell, 5).unwrap();
        fill(&mut portfolio, &mut engine, sell, 1, 5, 110);
        fill(&mut portfolio, &mut engine, sell, 1, 5, 110); // duplicate
        let position = portfolio.position(A).unwrap();
        assert_eq!(position.quantity_lots, -2);
        assert_eq!(position.entry_cost, 220);
        assert_eq!(position.realized_pnl, 29);
        assert_eq!(position.fees, 10);
        assert_eq!(portfolio.account(0).unwrap().cash, 10019);
    }

    #[test]
    fn markets_with_identical_local_slots_use_separate_currency_accounts() {
        let registry = MarketRegistry::new(vec![
            MarketDefinition::new("Binance", vec!["BTC".into()]).unwrap(),
            MarketDefinition::new("NSE", vec!["RELIANCE".into()]).unwrap(),
        ]).unwrap();
        let binance = InstrumentId::new(0, 0);
        let nse = InstrumentId::new(1, 0);
        let mut usdt = account("crypto", 1000, CollateralMode::Cross);
        usdt.currency = "USDT".into();
        let mut inr = account("equity", 50, CollateralMode::Cross);
        inr.currency = "INR".into();
        let mut portfolio = PortfolioEngine::new(&registry, PortfolioConfig {
            accounts: vec![usdt, inr], models: vec![MarginModel::CashSpot], groups: vec![],
            instruments: vec![risk(binance, 0, 0), risk(nse, 1, 0)],
        }).unwrap();
        let mut engine = OrderEngine::new(&registry);
        portfolio.mark(binance, 100.0).unwrap();
        portfolio.mark(nse, 100.0).unwrap();
        assert_eq!(submit(&mut portfolio, &mut engine, nse, Side::Buy, 1), Err(PortfolioError::InsufficientCash));
        let buy = submit(&mut portfolio, &mut engine, binance, Side::Buy, 1).unwrap();
        fill(&mut portfolio, &mut engine, buy, 1, 1, 100);
        assert_eq!(portfolio.position(binance).unwrap().quantity_lots, 1);
        assert_eq!(portfolio.position(nse).unwrap().quantity_lots, 0);
        assert_eq!(portfolio.account(1).unwrap().cash, 50);
        assert_eq!(portfolio.aggregate_equity(&[FxRate { numerator: 80, denominator: 1 }, FxRate { numerator: 1, denominator: 1 }]).unwrap(), 80050);
    }

    #[test]
    fn portfolio_margin_group_cannot_share_two_collateral_accounts() {
        let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["A".into(), "B".into()]).unwrap()]).unwrap();
        let model = MarginModel::Portfolio { group: 0, initial_shocks_bps: vec![-2000, 2000], maintenance_shocks_bps: vec![-1000, 1000],
            initial_floor_bps: 100, maintenance_floor_bps: 50 };
        let config = PortfolioConfig {
            accounts: vec![account("A", 1000, CollateralMode::Cross), account("B", 1000, CollateralMode::Cross)],
            models: vec![model], groups: vec![PortfolioMarginGroup { account: 0, scenarios: 2 }],
            instruments: vec![risk(A, 0, 0), risk(B, 1, 0)],
        };
        assert!(matches!(PortfolioEngine::new(&registry, config), Err(PortfolioError::InvalidConfiguration)));
    }

    #[test]
    fn reserves_cash_at_observed_ask_or_exact_buy_limit() {
        use crate::market::Quote;
        let mut instrument = risk(A, 0, 0);
        instrument.market_order_buffer_bps = 1000;
        let (mut portfolio, mut engine) = fixture(vec![account("cash", 10000, CollateralMode::Cross)],
            vec![MarginModel::CashSpot], vec![], vec![instrument]);
        portfolio.mark(A, 100.0).unwrap();
        let request = OrderRequest { instrument: A, side: Side::Buy, quantity_lots: 1, kind: OrderKind::Market };
        let order = engine.submit(0, request).unwrap();
        portfolio.reserve_with_quote(order, request, Some(Quote { timestamp_ns: 0, bid: 100.0, ask: 110.0, bid_size: 2.0, ask_size: 2.0 }), 0).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_cash, 121);
        let limit = OrderRequest { kind: OrderKind::Limit { price_ticks: 95 }, ..request };
        let limit_id = engine.submit(0, limit).unwrap();
        portfolio.reserve(limit_id, limit).unwrap();
        assert_eq!(portfolio.account(0).unwrap().reserved_cash, 216);
    }

    #[test]
    fn retaining_unaffordable_remainder_preserves_its_reservation() {
        let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["A".into()]).unwrap()]).unwrap();
        let mut portfolio = PortfolioEngine::with_cash_checks(&registry, PortfolioConfig {
            accounts: vec![account("cash", 1100, CollateralMode::Cross)],
            models: vec![MarginModel::CashSpot], groups: vec![], instruments: vec![risk(A, 0, 0)],
        }, CashCheckConfig { shortfall: CashShortfallPolicy::RetainRemainder, ..CashCheckConfig::default() }).unwrap();
        let mut engine = OrderEngine::new(&registry);
        portfolio.mark(A, 100.0).unwrap();
        let order = submit(&mut portfolio, &mut engine, A, Side::Buy, 10).unwrap();
        let decision = portfolio.affordable_fill(order, 150, 10).unwrap();
        assert_eq!(decision, CashDecision { lots: 2, cancel_remainder: false });
        fill(&mut portfolio, &mut engine, order, 1, decision.lots, 150);
        assert_eq!(portfolio.account(0).unwrap().cash, 800);
        assert_eq!(portfolio.account(0).unwrap().reserved_cash, 800);
        assert_eq!(portfolio.account(0).unwrap().available_cash().unwrap(), 0);
        assert_eq!(portfolio.affordable_fill(order, 150, 8).unwrap(), CashDecision { lots: 0, cancel_remainder: false });
    }

    #[test]
    fn cash_gap_affordability_includes_actual_rounded_fill_fees() {
        let mut instrument = risk(A, 0, 0);
        instrument.fee_bps = 100;
        let (mut portfolio, mut engine) = fixture(vec![account("cash", 1000, CollateralMode::Cross)],
            vec![MarginModel::CashSpot], vec![], vec![instrument]);
        portfolio.mark(A, 100.0).unwrap();
        let order = submit(&mut portfolio, &mut engine, A, Side::Buy, 9).unwrap();
        let decision = portfolio.affordable_fill(order, 200, 9).unwrap();
        assert_eq!(decision, CashDecision { lots: 4, cancel_remainder: true });
        fill(&mut portfolio, &mut engine, order, 1, decision.lots, 200);
        report(&mut portfolio, &mut engine, order, 2, ReportKind::CancelledForCash);
        let balance = portfolio.account(0).unwrap();
        assert_eq!(balance.cash, 192);
        assert_eq!(balance.fees, 8);
        assert_eq!(balance.reserved_cash, 0);
        assert_eq!(balance.reserved_fees, 0);
    }
}

#[cfg(test)]
#[path = "../benchmarks/active_lookup.rs"]
mod active_lookup;
