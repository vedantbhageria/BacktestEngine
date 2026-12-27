//! Long only. Buys a fixed quantity when the fast EMA crosses above the slow
//! EMA, and sells the whole position when it crosses below.

use anyhow::{Context, Result, ensure};
use backtest_engine::event_engine::{SnapshotView, Strategy};
use backtest_engine::indicator_plan::{IndicatorPlan, IndicatorRequest, IndicatorSpec, IndicatorUsage, IndicatorValue};
use backtest_engine::order::{OrderActions, OrderId, OrderKind, OrderRequest, OrderUpdate, ReportKind, Side};
use std::num::NonZeroUsize;
use crate::control_panel::StrategySettings;
use crate::recorder::Recorder;
use crate::replay::Recorded;

pub fn check(settings: &StrategySettings) -> Result<()> {
    let (fast, slow) = (settings.fast, settings.slow);
    ensure!(fast > 0 && fast < slow && slow <= 10_000, "EMA periods must satisfy 1 ≤ fast < slow ≤ 10,000");
    Ok(())
}

/// The strategy reads these by position: fast, slow, crossed up, crossed down.
pub fn indicators(settings: &StrategySettings) -> Result<IndicatorPlan> {
    let ema = |period| Ok::<_, anyhow::Error>(IndicatorSpec::Ema(NonZeroUsize::new(period).context("EMA period must be positive")?));
    let specs = [ema(settings.fast)?, ema(settings.slow)?,
        IndicatorSpec::CrossAbove { left: 0, right: 1 }, IndicatorSpec::CrossAbove { left: 1, right: 0 }];
    Ok(IndicatorPlan::new(specs.into_iter().map(|spec| IndicatorRequest { spec, usage: IndicatorUsage::Strategy }).collect())?)
}

pub struct EmaCrossover {
    slow: usize,
    quantity_lots: u64,
    working: Vec<Option<OrderId>>,
    recorder: Recorder,
}

impl EmaCrossover {
    pub fn new(settings: &StrategySettings, quantity_lots: u64, instruments: usize, recorder: Recorder) -> Self {
        Self { slow: settings.slow, quantity_lots, working: vec![None; instruments], recorder }
    }
}

impl Recorded for EmaCrossover {
    fn recorder(&self) -> &Recorder { &self.recorder }
    fn into_recorder(self) -> Recorder { self.recorder }
}

impl Strategy for EmaCrossover {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
        self.recorder.begin_bar(orders);
        let ready = self.recorder.bars_seen >= self.slow;
        for event in view.iter() {
            let slot = event.instrument.slot as usize;
            let crossed = |index: usize| ready && event.indicators[index] == IndicatorValue::Signal(true);
            let signal = if crossed(3) { -1 } else if crossed(2) { 1 } else { 0 };
            self.recorder.bar(slot, event.indicators[0].as_scalar(), event.indicators[1].as_scalar(), signal);
            if signal == 0 { continue; }
            let working = &mut self.working[slot];
            if working.is_some_and(|id| orders.order(id).is_some_and(|order| !order.status.is_terminal())) {
                continue;
            }
            let portfolio = orders.portfolio().expect("Chart strategy portfolio");
            let position = portfolio.position(event.instrument).expect("Known chart instrument").quantity_lots;
            let action = if signal == 1 && position == 0 {
                Some((Side::Buy, self.quantity_lots))
            } else if signal == -1 && position > 0 {
                Some((Side::Sell, u64::try_from(position).expect("Long position quantity")))
            } else { None };
            if let Some((side, quantity_lots)) = action {
                *working = Some(orders.submit(OrderRequest {
                    instrument: event.instrument, side, quantity_lots, kind: OrderKind::Market,
                }).expect("Valid EMA order"));
            }
        }
    }

    fn on_order_update(&mut self, update: &OrderUpdate, orders: &mut OrderActions<'_>) {
        if let ReportKind::Fill(fill) = update.report.kind { self.recorder.fill(update, fill, orders); }
    }
}
