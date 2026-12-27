//! Collects what a run shows afterwards: counts for every run, and chart
//! history when it was requested. Strategies report here and stay free of
//! storage details.

use anyhow::{Context, Result};
use backtest_engine::margin::Money;
use backtest_engine::order::{Fill, OrderActions, OrderUpdate, Side};
use crate::account_history::{AccountHistory, RecordedFill};
use market_data::candles::INTERVAL_MS;
use crate::control_panel::{FillAt, SandboxDials};
use crate::data_manager::MarketData;
use crate::results::Charge;

pub struct InstrumentSeries { pub fast: Vec<f64>, pub slow: Vec<f64>, pub signals: Vec<i8> }

/// A finished run kept for its charts.
pub struct StoredRun {
    pub data: MarketData,
    pub series: Vec<InstrumentSeries>,
    pub account: AccountHistory,
    pub positions: Vec<f64>,
    // Dropped last so the budget is credited after the buffers are freed.
    pub charge: Charge<StoredRun>,
}

impl StoredRun {
    pub fn allocated_bytes(&self) -> usize {
        self.data.allocated_bytes() + self.series.capacity() * size_of::<InstrumentSeries>()
            + self.series.iter().map(|item| (item.fast.capacity() + item.slow.capacity()) * size_of::<f64>()
                + item.signals.capacity()).sum::<usize>()
            + self.account.allocated_bytes() + self.positions.capacity() * size_of::<f64>()
    }
}

/// Bytes to reserve before a capture, and the part left for growing fill lists.
pub fn capture_bytes(data: &MarketData) -> (usize, usize) {
    let (rows, count, bars) = (data.rows(), data.candles.len(), data.total_bars());
    // One byte per bar covers about one fill every 48 bars. Busier strategies
    // extend their reservation while running.
    let spare = bars;
    let fixed = data.allocated_bytes() + count * (size_of::<InstrumentSeries>() + size_of::<f64>());
    (fixed + bars * (2 * size_of::<f64>() + size_of::<i8>()) + AccountHistory::starting_bytes(rows, count) + spare, spare)
}

pub struct ChartCapture { pub series: Vec<InstrumentSeries>, pub account: AccountHistory, pub charge: Charge<StoredRun> }

pub struct Recorder {
    price_tick: f64,
    quantity_lot: f64,
    money_scale: Money,
    fill_at: FillAt,
    first_ms: i64,
    pub bars_seen: usize,
    pub signals: usize,
    pub fills: usize,
    pub chart: Option<ChartCapture>,
    /// Strategy callbacks cannot fail. The replay loop stops on this error.
    pub error: Option<anyhow::Error>,
}

impl Recorder {
    /// A charge asks for chart history and pays for its memory.
    pub fn new(data: &MarketData, sandbox: &SandboxDials, money_scale: Money, charge: Option<Charge<StoredRun>>) -> Self {
        let (rows, units) = (data.rows(), &sandbox.instrument);
        let chart = charge.map(|charge| ChartCapture {
            series: data.candles.iter().map(|_| InstrumentSeries { fast: Vec::with_capacity(rows), slow: Vec::with_capacity(rows),
                signals: Vec::with_capacity(rows) }).collect(),
            account: AccountHistory::new(rows, data.candles.len(), units.quantity_lot), charge,
        });
        Self { price_tick: units.price_tick, quantity_lot: units.quantity_lot, money_scale, fill_at: sandbox.execution.fill_at,
            first_ms: data.first_ms(), bars_seen: 0, signals: 0, fills: 0, chart, error: None }
    }

    /// Once per timestamp, before the strategy acts. Orders that were waiting
    /// have already filled in this candle.
    pub fn begin_bar(&mut self, orders: &OrderActions<'_>) {
        self.bars_seen += 1;
        if let Some(ChartCapture { account, .. }) = &mut self.chart {
            let (equity, cash) = balance(orders, self.money_scale);
            account.equity.push(equity);
            account.cash.push(cash);
        }
    }

    /// Once per instrument and timestamp. `signal` is 1 to buy, -1 to sell, or 0.
    pub fn bar(&mut self, slot: usize, fast: Option<f64>, slow: Option<f64>, signal: i8) {
        if let Some(chart) = &mut self.chart {
            let series = &mut chart.series[slot];
            series.fast.push(fast.unwrap_or(f64::NAN));
            series.slow.push(slow.unwrap_or(f64::NAN));
            series.signals.push(signal);
        }
        self.signals += usize::from(signal != 0);
    }

    pub fn fill(&mut self, update: &OrderUpdate, fill: Fill, orders: &OrderActions<'_>) {
        self.fills += 1;
        if self.error.is_some() { return; }
        let Some(chart) = &mut self.chart else { return };
        let account = &mut chart.account;
        let time = update.report.timestamp_ns / 1_000_000;
        // A fill normally belongs to the candle that is noted next. Only
        // same_close fills at the end of a candle that was already noted, so
        // that note is corrected.
        let mut candle = account.equity.len();
        if self.fill_at == FillAt::SameClose && candle > 0 && time == self.first_ms + candle as i64 * INTERVAL_MS {
            candle -= 1;
            (account.equity[candle], account.cash[candle]) = balance(orders, self.money_scale);
        }
        self.error = chart.push_fill(update.order.request.instrument.slot as usize, RecordedFill {
            time, buy: update.order.request.side == Side::Buy,
            price: fill.price_ticks as f64 * self.price_tick,
            quantity: fill.quantity_lots as f64 * self.quantity_lot,
            order_id: update.order.id.value(), candle: candle as u32,
        }).context("Recording fills").err();
    }

    /// Every bar must have been recorded exactly once.
    pub fn is_complete(&self, rows: usize) -> bool {
        self.bars_seen == rows && self.chart.as_ref().is_none_or(|chart| chart.account.equity.len() == rows && chart.account.cash.len() == rows
            && chart.series.iter().all(|item| item.fast.len() == rows && item.slow.len() == rows && item.signals.len() == rows))
    }
}

/// The account's equity and cash right now.
fn balance(orders: &OrderActions<'_>, money_scale: Money) -> (f64, f64) {
    let balance = orders.portfolio().unwrap().account(0).unwrap();
    let money = |value: Money| value as f64 / money_scale as f64;
    (money(balance.equity().unwrap()), money(balance.cash))
}

impl ChartCapture {
    fn push_fill(&mut self, slot: usize, fill: RecordedFill) -> Result<()> {
        let fills = &mut self.account.fills[slot];
        if fills.len() == fills.capacity() {
            // Both lists exist while the old one is copied, so charge the new one first.
            let old = fills.capacity();
            let new = (old * 2).max(4);
            self.charge.take(new * size_of::<RecordedFill>())?;
            fills.reserve_exact(new - old);
            self.charge.give_back(old * size_of::<RecordedFill>());
        }
        fills.push(fill);
        Ok(())
    }
}
