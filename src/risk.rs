//! The risk engine: limits that can stop an order before the cash check.
//! An order that only reduces a position always passes.

use crate::margin::{Money, PortfolioError, add, rate_ceil, sub};
use crate::order::{OrderKind, OrderRequest, RejectionReason, Side};
use crate::portfolio::PortfolioEngine;

const DAY_NS: i64 = 86_400_000_000_000;

/// The limits of one account, in that account's money units. `None` is off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RiskLimits {
    /// An order is valued at its limit price, or at the latest price if it has none.
    pub max_order_value: Option<Money>,
    /// The most to hold in one instrument, as if every open order had filled.
    pub max_position_value: Option<Money>,
    /// Hundredths of a percent of what the account was worth when the UTC day began.
    /// Once lost, nothing new is bought or sold short until the next day.
    pub max_daily_loss_bps: Option<u32>,
}

/// How many orders each limit has stopped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RiskStops { pub order_value: usize, pub position_value: usize, pub daily_loss: usize }

impl RiskStops {
    pub fn total(&self) -> usize { self.order_value + self.position_value + self.daily_loss }
}

struct AccountRisk {
    limits: RiskLimits,
    /// The daily loss is reached when the account is worth this or less.
    floor: Money,
    stopped: bool,
}

pub(crate) struct RiskEngine {
    accounts: Vec<AccountRisk>,
    watches_losses: bool,
    day: Option<i64>,
    pub stops: RiskStops,
}

impl RiskEngine {
    /// `limits` has one entry for each account. Without any limit there is no
    /// risk engine, so it costs nothing.
    pub fn new(limits: &[RiskLimits], portfolio: Option<&PortfolioEngine>) -> Result<Option<Self>, PortfolioError> {
        if limits.iter().all(|limits| *limits == RiskLimits::default()) { return Ok(None); }
        let valid = |limits: &RiskLimits| [limits.max_order_value, limits.max_position_value].into_iter().flatten().all(|value| value > 0)
            && limits.max_daily_loss_bps.is_none_or(|bps| (1..=10_000).contains(&bps));
        if portfolio.map(PortfolioEngine::account_count) != Some(limits.len()) || !limits.iter().all(valid) {
            return Err(PortfolioError::InvalidConfiguration);
        }
        Ok(Some(Self {
            accounts: limits.iter().map(|&limits| AccountRisk { limits, floor: 0, stopped: false }).collect(),
            watches_losses: limits.iter().any(|limits| limits.max_daily_loss_bps.is_some()),
            day: None, stops: RiskStops::default(),
        }))
    }

    /// Call before each new price. Midnight itself belongs to the day that ends,
    /// because a candle that closes at midnight covers that day.
    #[inline]
    pub fn before_event(&mut self, timestamp_ns: i64, portfolio: &PortfolioEngine) -> Result<(), PortfolioError> {
        if !self.watches_losses { return Ok(()); }
        let day = timestamp_ns.saturating_sub(1).div_euclid(DAY_NS);
        let new_day = self.day.replace(day) != Some(day);
        for (id, account) in self.accounts.iter_mut().enumerate() {
            let Some(bps) = account.limits.max_daily_loss_bps else { continue; };
            let equity = portfolio.account(id).ok_or(PortfolioError::InvalidConfiguration)?.equity()?;
            if new_day {
                account.floor = sub(equity, rate_ceil(equity.max(0), bps)?)?;
                account.stopped = false;
            }
            account.stopped |= equity <= account.floor;
        }
        Ok(())
    }

    /// The limit that this order would break, if any. The portfolio already
    /// counts the orders before it, so orders sent together share the limits.
    pub fn check(&mut self, request: OrderRequest, portfolio: &PortfolioEngine) -> Result<Option<RejectionReason>, PortfolioError> {
        // The cash check rejects an order that has no account or no price yet.
        let (Some(instrument), Some(position)) = (portfolio.instrument(request.instrument), portfolio.position(request.instrument)) else { return Ok(None); };
        let lots = Money::from(request.quantity_lots);
        // Counted in the direction of the order, so an opposite position is negative.
        let (held, open) = match request.side {
            Side::Buy => (position.quantity_lots, position.pending_buy_lots),
            Side::Sell => (-position.quantity_lots, position.pending_sell_lots),
        };
        let after = add(add(held, open)?, lots)?;
        if after <= 0 { return Ok(None); }

        let account = &mut self.accounts[instrument.account];
        if account.limits.max_daily_loss_bps.is_some() {
            account.stopped |= portfolio.account(instrument.account).ok_or(PortfolioError::InvalidConfiguration)?.equity()? <= account.floor;
        }
        let latest = Money::from(position.mark_ticks);
        let price = match (request.kind, request.side) {
            (OrderKind::Market, _) => latest,
            (OrderKind::Limit { price_ticks }, Side::Buy) => price_ticks.into(),
            // A sell limit below the market fills at the better market price.
            (OrderKind::Limit { price_ticks }, Side::Sell) => latest.max(price_ticks.into()),
        };
        let exceeds = |limit: Option<Money>, lots: Money, price: Money| limit.is_some_and(|limit| {
            lots.checked_mul(price).and_then(|value| value.checked_mul(instrument.tick_lot_value)).is_none_or(|value| value > limit)
        });
        let (reason, stops) = if account.stopped {
            (RejectionReason::DailyLossLimit, &mut self.stops.daily_loss)
        } else if exceeds(account.limits.max_order_value, lots, price) {
            (RejectionReason::OrderValueLimit, &mut self.stops.order_value)
        } else if exceeds(account.limits.max_position_value, after, price.max(latest)) {
            (RejectionReason::PositionValueLimit, &mut self.stops.position_value)
        } else { return Ok(None); };
        *stops += 1;
        Ok(Some(reason))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_engine::{CentralEventEngine, IndicatorProducer, SnapshotBatch, SnapshotView, Strategy};
    use crate::execution::{CandleModel, ExecutionConfig, ExecutionSimulator, ExecutionUnits, LiquidityModel, SlippageModel, SpreadModel};
    use crate::history::Bar;
    use crate::indicator_plan::IndicatorPlan;
    use crate::margin::MarginModel;
    use crate::market::{InstrumentId, MarketDefinition, MarketRegistry, Quote};
    use crate::order::{OrderActions, OrderId, OrderUpdate, ReportKind};
    use crate::portfolio::{AccountBalance, CollateralAccount, CollateralMode, InstrumentRisk, PortfolioConfig};
    use std::cell::RefCell;
    use std::collections::HashMap;

    const MINUTE: i64 = 60_000_000_000;
    const DAY: i64 = 1440;
    const SPOT: MarginModel = MarginModel::CashSpot;
    const MARGIN: MarginModel = MarginModel::Fixed { initial_bps: 1_000, maintenance_bps: 500 };
    const ORDER: Option<RejectionReason> = Some(RejectionReason::OrderValueLimit);
    const POSITION: Option<RejectionReason> = Some(RejectionReason::PositionValueLimit);
    const LOSS: Option<RejectionReason> = Some(RejectionReason::DailyLossLimit);

    fn order(slot: u32, side: Side, quantity_lots: u64, limit: Option<i64>) -> OrderRequest {
        let kind = limit.map_or(OrderKind::Market, |price_ticks| OrderKind::Limit { price_ticks });
        OrderRequest { instrument: InstrumentId::new(0, slot), side, quantity_lots, kind }
    }
    fn buy(lots: u64) -> OrderRequest { order(0, Side::Buy, lots, None) }
    fn sell(lots: u64) -> OrderRequest { order(0, Side::Sell, lots, None) }

    #[derive(Default)]
    struct Script { cancel: RefCell<Option<OrderId>>, send: RefCell<Vec<OrderRequest>>, ledger: RefCell<Ledger> }

    impl Strategy for Script {
        fn on_snapshot(&mut self, _: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
            // It may have filled during this candle.
            let open = self.cancel.take().filter(|&id| !orders.order(id).unwrap().status.is_terminal());
            if let Some(id) = open { orders.cancel(id).unwrap(); }
            for request in self.send.take() { orders.submit(request).unwrap(); }
        }
        fn on_order_update(&mut self, update: &OrderUpdate, _: &mut OrderActions<'_>) { self.ledger.borrow_mut().update(update); }
    }

    /// Works out every decision a second time, from nothing but the prices,
    /// orders and fills that a strategy sees.
    #[derive(Default)]
    struct Ledger {
        accounts: Vec<LedgerAccount>,
        owner: Vec<usize>,
        lots: Vec<Money>,
        latest: Vec<Money>,
        open: HashMap<OrderId, (OrderRequest, u64)>,
        fee_bps: Money,
        day: Option<i64>,
        decisions: HashMap<Option<RejectionReason>, usize>,
    }

    #[derive(Default)]
    struct LedgerAccount { limits: RiskLimits, cash: Money, start: Money, stopped: bool }

    impl Ledger {
        fn equity(&self, account: usize) -> Money {
            self.accounts[account].cash + (0..self.lots.len()).filter(|&slot| self.owner[slot] == account).map(|slot| self.lots[slot] * self.latest[slot]).sum::<Money>()
        }
        fn watch(&mut self) {
            for id in 0..self.accounts.len() {
                let equity = self.equity(id);
                let account = &mut self.accounts[id];
                let Some(bps) = account.limits.max_daily_loss_bps else { continue; };
                account.stopped |= (account.start - equity) * 10_000 >= account.start * Money::from(bps);
            }
        }
        fn before(&mut self, minute: i64, prices: &[f64]) {
            self.watch();
            let day = (minute - 1).div_euclid(DAY);
            if self.day.replace(day) != Some(day) {
                for id in 0..self.accounts.len() { (self.accounts[id].start, self.accounts[id].stopped) = (self.equity(id), false); }
            }
            for (latest, &price) in self.latest.iter_mut().zip(prices) { *latest = price as Money; }
        }
        fn expected(&mut self, request: OrderRequest) -> Option<RejectionReason> {
            self.watch();
            let slot = request.instrument.slot as usize;
            let account = &self.accounts[self.owner[slot]];
            let (lots, latest) = (Money::from(request.quantity_lots), self.latest[slot]);
            let open = self.open.values().filter(|(other, _)| (other.instrument, other.side) == (request.instrument, request.side))
                .map(|(_, remaining)| Money::from(*remaining)).sum::<Money>();
            let after = open + lots + if request.side == Side::Buy { self.lots[slot] } else { -self.lots[slot] };
            let price = match request.kind {
                OrderKind::Market => latest,
                OrderKind::Limit { price_ticks } if request.side == Side::Buy => price_ticks.into(),
                OrderKind::Limit { price_ticks } => latest.max(price_ticks.into()),
            };
            if after <= 0 { None }
            else if account.stopped { LOSS }
            else if account.limits.max_order_value.is_some_and(|limit| lots * price > limit) { ORDER }
            else if account.limits.max_position_value.is_some_and(|limit| after * price.max(latest) > limit) { POSITION }
            else { None }
        }
        fn update(&mut self, update: &OrderUpdate) {
            let (id, request) = (update.order.id, update.order.request);
            if update.report.sequence == 1 {
                let decision = Some(update.order.rejection_reason).filter(|reason| [ORDER, POSITION, LOSS].contains(reason)).flatten();
                assert_eq!(decision, self.expected(request), "{update:?}");
                *self.decisions.entry(decision).or_default() += 1;
                self.open.insert(id, (request, request.quantity_lots));
            }
            if let ReportKind::Fill(fill) = update.report.kind {
                let slot = request.instrument.slot as usize;
                let lots = Money::from(fill.quantity_lots) * if request.side == Side::Buy { 1 } else { -1 };
                let value = lots * Money::from(fill.price_ticks);
                self.accounts[self.owner[slot]].cash -= value + (value.abs() * self.fee_bps + 9_999) / 10_000;
                self.lots[slot] += lots;
                self.open.get_mut(&id).unwrap().1 -= fill.quantity_lots;
            }
            if update.order.status.is_terminal() { self.open.remove(&id); }
        }
    }

    struct Desk { engine: CentralEventEngine<Script>, simulator: ExecutionSimulator, producer: IndicatorProducer, batch: SnapshotBatch }

    impl Desk {
        /// Each account starts with 1000. `owner` names the account of each instrument.
        fn new(model: MarginModel, fee_bps: u32, owner: &[usize], limits: &[RiskLimits]) -> Result<Self, PortfolioError> {
            let count = owner.iter().max().unwrap() + 1;
            let market = MarketDefinition::new("Test", (0..owner.len()).map(|slot| slot.to_string()).collect()).unwrap();
            let registry = MarketRegistry::new(vec![market]).unwrap();
            let config = PortfolioConfig {
                accounts: (0..count).map(|id| CollateralAccount { name: id.to_string(), currency: "USD".into(), money_scale: 1,
                    initial_cash: 1000, mode: CollateralMode::Cross }).collect(),
                models: vec![model], groups: vec![],
                instruments: owner.iter().enumerate().map(|(slot, &account)| InstrumentRisk { instrument: InstrumentId::new(0, slot as u32),
                    account, model: 0, price_tick: 1.0, tick_lot_value: 1, fee_bps, market_order_buffer_bps: 0 }).collect(),
            };
            let accounts = (0..count).map(|id| LedgerAccount { limits: limits.get(id).copied().unwrap_or_default(), cash: 1000, ..Default::default() }).collect();
            let ledger = Ledger { accounts, owner: owner.to_vec(), lots: vec![0; owner.len()], latest: vec![0; owner.len()], fee_bps: fee_bps.into(), ..Default::default() };
            let mut engine = CentralEventEngine::with_portfolio(&registry, 0, Script { ledger: ledger.into(), ..Default::default() }, config)?;
            engine.set_risk_limits(limits)?;
            let simulator = ExecutionSimulator::new(&registry, ExecutionConfig {
                candle: CandleModel::CompletedVolume, liquidity: LiquidityModel::FixedLots(1000), spread: SpreadModel::FixedPercent(0.0),
                slippage: SlippageModel::None, latency_ns: 0, units: ExecutionUnits { price_tick: 1.0, quantity_lot: 1.0 }, ..ExecutionConfig::default()
            }).unwrap();
            let producer = IndicatorProducer::new(&IndicatorPlan::new(vec![]).unwrap(), &registry);
            Ok(Self { engine, simulator, producer, batch: SnapshotBatch::new(owner.len(), 0) })
        }

        fn one(model: MarginModel, limits: RiskLimits) -> Self { Self::new(model, 0, &[0], &[limits]).unwrap() }

        /// One candle per instrument. Waiting orders fill at its close, then
        /// `orders` are sent. Returns why each was rejected, if it was.
        fn candle(&mut self, minute: i64, prices: &[f64], orders: &[OrderRequest]) -> Vec<Option<RejectionReason>> {
            let (before, time) = (self.engine.orders().len(), minute * MINUTE);
            self.engine.strategy().ledger.borrow_mut().before(minute, prices);
            self.engine.strategy().send.replace(orders.to_vec());
            let bars = prices.iter().enumerate().map(|(slot, &price)| (InstrumentId::new(0, slot as u32),
                Bar { timestamp_ns: time, open: price, high: price, low: price, close: price, volume: 1.0 })).collect::<Vec<_>>();
            self.producer.fill_candles(&mut self.batch, time - MINUTE, time, bars.into_iter()).unwrap();
            self.engine.process_with_simulator(&mut self.batch, &mut self.simulator).unwrap();
            self.engine.orders()[before..].iter().map(|order| order.rejection_reason).collect()
        }

        /// Several days of random prices, orders and cancellations.
        fn random_days(&mut self, seed: u64) {
            let mut state = seed;
            let mut random = |below: u64| { state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407); (state >> 33) % below };
            let mut prices = vec![100.0; self.engine.strategy().ledger.borrow().lots.len()];
            let mut minute = 0;
            for _ in 0..300 {
                minute += 1 + random(60) as i64;
                for price in &mut prices { *price = (*price + random(7) as f64 - 3.0).max(20.0); }
                let orders = (0..random(4)).map(|_| {
                    let slot = random(prices.len() as u64) as usize;
                    let limit = (random(2) == 0).then(|| prices[slot] as i64 + random(11) as i64 - 5);
                    order(slot as u32, if random(2) == 0 { Side::Buy } else { Side::Sell }, 1 + random(4), limit)
                }).collect::<Vec<_>>();
                let open = self.engine.orders().iter().find(|order| !order.status.is_terminal()).map(|order| order.id);
                self.engine.strategy().cancel.replace(open.filter(|_| random(3) == 0));
                self.candle(minute, &prices, &orders);
            }
        }

        fn account(&self, id: usize) -> AccountBalance { *self.engine.portfolio().unwrap().account(id).unwrap() }
        fn lots(&self) -> Money { self.engine.portfolio().unwrap().position(InstrumentId::new(0, 0)).unwrap().quantity_lots }
    }

    #[test]
    fn an_order_is_valued_at_its_own_price() {
        let limit = |side, lots, price| order(0, side, lots, Some(price));
        let mut desk = Desk::one(MARGIN, RiskLimits { max_order_value: Some(500), ..Default::default() });
        let reasons = desk.candle(1, &[100.0], &[buy(5), buy(6), limit(Side::Buy, 10, 50), limit(Side::Buy, 11, 50),
            limit(Side::Buy, 2, 250), limit(Side::Buy, 2, 251), limit(Side::Sell, 5, 1), limit(Side::Sell, 6, 1), limit(Side::Sell, 3, 200)]);
        assert_eq!(reasons, [None, ORDER, None, ORDER, None, ORDER, None, ORDER, ORDER]);
        assert_eq!(desk.engine.risk_stops(), RiskStops { order_value: 5, ..Default::default() });
        assert_eq!(desk.engine.order_counts(), (9, 5));
    }

    #[test]
    fn orders_sent_together_share_the_position_limit() {
        let mut desk = Desk::one(SPOT, RiskLimits { max_position_value: Some(600), ..Default::default() });
        assert_eq!(desk.candle(1, &[100.0], &[buy(4), buy(2), buy(1)]), [None, None, POSITION]);
        // The rejected order set no cash aside.
        assert_eq!(desk.account(0).reserved_cash, 600);
        assert_eq!(desk.candle(2, &[100.0], &[buy(1), sell(1), buy(1)]), [POSITION, None, POSITION]);
        assert_eq!(desk.candle(3, &[100.0], &[]), []);
        assert_eq!(desk.lots(), 5);
        // One more lot fits at 100, but not at 101.
        assert_eq!(desk.candle(4, &[101.0], &[buy(1)]), [POSITION]);
        assert_eq!(desk.candle(5, &[100.0], &[buy(1)]), [None]);
        assert_eq!(desk.engine.risk_stops(), RiskStops { position_value: 4, ..Default::default() });
    }

    #[test]
    fn an_order_that_only_reduces_a_position_always_passes() {
        for (opening, closing, losing_price) in [(Side::Buy, Side::Sell, 99.0), (Side::Sell, Side::Buy, 101.0)] {
            let (open, close) = (|lots| order(0, opening, lots, None), |lots| order(0, closing, lots, None));
            let mut desk = Desk::one(MARGIN, RiskLimits { max_order_value: Some(300), max_position_value: Some(900), max_daily_loss_bps: Some(1) });
            assert_eq!(desk.candle(1, &[100.0], &[open(3), open(3), open(3)]), [None; 3]);
            assert_eq!(desk.candle(2, &[100.0], &[]), []);
            assert_eq!(desk.lots().abs(), 9);
            // 5 and 4 close all 9 lots. The last one would open the other side.
            assert_eq!(desk.candle(3, &[losing_price], &[open(1), close(5), close(4), close(1)]), [LOSS, None, None, LOSS]);
            assert_eq!(desk.candle(4, &[losing_price], &[]), []);
            assert_eq!(desk.lots(), 0);
        }
    }

    #[test]
    fn a_daily_loss_blocks_new_positions_until_the_next_day() {
        let mut desk = Desk::one(SPOT, RiskLimits { max_daily_loss_bps: Some(1_000), ..Default::default() });
        assert_eq!(desk.candle(1, &[100.0], &[buy(5)]), [None]);
        assert_eq!(desk.candle(2, &[100.0], &[]), []);
        // Down 95 of the 100 allowed.
        assert_eq!(desk.candle(3, &[81.0], &[buy(1)]), [None]);
        assert_eq!(desk.candle(4, &[81.0], &[sell(1)]), [None]);
        assert_eq!(desk.candle(5, &[81.0], &[]), []);
        // The limit is reached without any order, then the price recovers.
        assert_eq!(desk.candle(6, &[80.0], &[]), []);
        assert_eq!(desk.candle(7, &[120.0], &[buy(1), sell(1)]), [LOSS, None]);
        // The candle that closes at midnight still covers the old day.
        assert_eq!(desk.candle(DAY, &[120.0], &[buy(1)]), [LOSS]);
        assert_eq!(desk.candle(DAY + 1, &[120.0], &[buy(1)]), [None]);
        // The new day may lose 110, a tenth of what the account is worth now.
        assert_eq!(desk.account(0).equity(), Ok(1100));
        assert_eq!(desk.candle(DAY + 2, &[120.0], &[]), []);
        assert_eq!(desk.candle(DAY + 3, &[99.0], &[buy(1)]), [None]);
        assert_eq!(desk.candle(DAY + 4, &[97.0], &[buy(1)]), [LOSS]);
        assert_eq!(desk.engine.risk_stops(), RiskStops { daily_loss: 3, ..Default::default() });
    }

    #[test]
    fn quotes_count_towards_the_daily_loss() {
        let mut desk = Desk::one(SPOT, RiskLimits { max_daily_loss_bps: Some(1_000), ..Default::default() });
        desk.candle(1, &[100.0], &[buy(5)]);
        desk.candle(2, &[100.0], &[]);
        for (second, price) in [(1, 79.0), (2, 120.0)] {
            desk.engine.strategy().ledger.borrow_mut().before(3, &[price]);
            let quote = Quote { timestamp_ns: 2 * MINUTE + second * 1_000_000_000, bid: price, ask: price, bid_size: 1.0, ask_size: 1.0 };
            desk.engine.process_quote_with_simulator(InstrumentId::new(0, 0), quote, &mut desk.simulator).unwrap();
        }
        assert_eq!(desk.candle(3, &[120.0], &[buy(1)]), [LOSS]);
    }

    #[test]
    fn each_account_has_its_own_limits() {
        // The first instrument belongs to the second account.
        let mut desk = Desk::new(SPOT, 0, &[1, 0], &[RiskLimits { max_daily_loss_bps: Some(1_000), ..Default::default() },
            RiskLimits { max_order_value: Some(500), ..Default::default() }]).unwrap();
        let lots = |slot, lots| order(slot, Side::Buy, lots, None);
        assert_eq!(desk.candle(1, &[100.0, 100.0], &[lots(1, 6), lots(0, 6), lots(0, 5)]), [None, ORDER, None]);
        assert_eq!(desk.candle(2, &[100.0, 100.0], &[]), []);
        assert_eq!(desk.candle(3, &[80.0, 100.0], &[lots(1, 1), lots(0, 1)]), [None, None]);
        assert_eq!(desk.candle(4, &[100.0, 80.0], &[lots(1, 1), lots(0, 1)]), [LOSS, None]);
    }

    #[test]
    fn every_random_decision_matches_a_plain_recount() {
        let limits = RiskLimits { max_order_value: Some(300), max_position_value: Some(500), max_daily_loss_bps: Some(200) };
        let mut decisions = HashMap::<_, usize>::new();
        for seed in 1..=60 {
            let mut desk = Desk::new(if seed % 2 == 0 { SPOT } else { MARGIN }, 10, &[0, 1, 0], &[limits, limits]).unwrap();
            desk.random_days(seed);
            let ledger = desk.engine.strategy().ledger.borrow();
            for id in 0..2 { assert_eq!(desk.account(id).equity(), Ok(ledger.equity(id)), "seed {seed}"); }
            for (&decision, count) in &ledger.decisions { *decisions.entry(decision).or_default() += count; }
        }
        for decision in [None, ORDER, POSITION, LOSS] { assert!(decisions[&decision] > 500, "{decisions:?}"); }
    }

    #[test]
    fn limits_that_are_never_reached_change_nothing() {
        let run = |model: &MarginModel, limits: &[RiskLimits]| {
            let mut desk = Desk::new(model.clone(), 10, &[0, 1, 0], limits).unwrap();
            desk.random_days(7);
            (desk.engine.orders().to_vec(), desk.account(0), desk.account(1), desk.engine.risk_stops())
        };
        // With borrowed money, an account can lose everything in one day.
        for (model, max_daily_loss_bps) in [(SPOT, Some(10_000)), (MARGIN, None)] {
            let huge = RiskLimits { max_order_value: Some(Money::MAX), max_position_value: Some(Money::MAX), max_daily_loss_bps };
            let off = run(&model, &[]);
            assert!(off.0.len() > 300);
            assert_eq!(run(&model, &[RiskLimits::default(); 2]), off);
            assert_eq!(run(&model, &[huge; 2]), off);
        }
    }

    #[test]
    fn unusable_limits_are_refused() {
        let error = |limits: &[RiskLimits]| Desk::new(SPOT, 0, &[0], limits).err();
        let set = RiskLimits { max_order_value: Some(1), ..Default::default() };
        for limits in [RiskLimits { max_order_value: Some(0), ..Default::default() }, RiskLimits { max_position_value: Some(-1), ..Default::default() },
            RiskLimits { max_daily_loss_bps: Some(0), ..Default::default() }, RiskLimits { max_daily_loss_bps: Some(10_001), ..Default::default() }] {
            assert_eq!(error(&[limits]), Some(PortfolioError::InvalidConfiguration), "{limits:?}");
        }
        assert_eq!(error(&[set; 2]), Some(PortfolioError::InvalidConfiguration));
        assert_eq!(error(&[set]), None);
        // Limits need an account to watch.
        assert_eq!(RiskEngine::new(&[set], None).err(), Some(PortfolioError::InvalidConfiguration));
        assert!(RiskEngine::new(&[RiskLimits::default(); 3], None).unwrap().is_none());
    }
}
