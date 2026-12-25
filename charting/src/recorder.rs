//! Collects what a run shows afterwards: counts for every run, and chart
//! history when it was requested. Strategies report here and stay free of
//! storage details.

use anyhow::{Context, Result};
use backtest_engine::margin::Money;
use backtest_engine::order::{Fill, OrderActions, OrderUpdate, Side};
use serde::Serialize;
use crate::control_panel::InstrumentDials;
use crate::data_manager::MarketData;
use crate::results::Charge;

#[derive(Serialize)]
pub struct ChartFill { pub time: i64, pub side: &'static str, pub price: f64, pub quantity: f64, pub order_id: u64 }

pub struct InstrumentSeries { pub fast: Vec<f64>, pub slow: Vec<f64>, pub signals: Vec<i8>, pub fills: Vec<ChartFill> }

/// A finished run kept for its charts.
pub struct StoredRun {
    pub data: MarketData,
    pub series: Vec<InstrumentSeries>,
    pub equity: Vec<f64>,
    pub positions: Vec<f64>,
    // Dropped last so the budget is credited after the buffers are freed.
    pub charge: Charge<StoredRun>,
}

impl StoredRun {
    pub fn allocated_bytes(&self) -> usize {
        self.data.allocated_bytes() + self.series.capacity() * size_of::<InstrumentSeries>()
            + self.series.iter().map(|item| (item.fast.capacity() + item.slow.capacity()) * size_of::<f64>()
                + item.signals.capacity() + item.fills.capacity() * size_of::<ChartFill>()).sum::<usize>()
            + (self.equity.capacity() + self.positions.capacity()) * size_of::<f64>()
    }
}

/// Bytes to reserve before a capture, and the part left for growing fill lists.
pub fn capture_bytes(data: &MarketData) -> (usize, usize) {
    let (rows, count, bars) = (data.rows(), data.candles.len(), data.total_bars());
    // One byte per bar covers about one fill every 48 bars. Busier strategies
    // extend their reservation while running.
    let spare = bars;
    let fixed = data.allocated_bytes() + count * (size_of::<InstrumentSeries>() + size_of::<f64>());
    (fixed + bars * (2 * size_of::<f64>() + size_of::<i8>()) + rows * size_of::<f64>() + spare, spare)
}

pub struct ChartCapture { pub series: Vec<InstrumentSeries>, pub equity: Vec<f64>, pub charge: Charge<StoredRun> }

pub struct Recorder {
    units: InstrumentDials,
    money_scale: Money,
    pub bars_seen: usize,
    pub signals: usize,
    pub fills: usize,
    pub chart: Option<ChartCapture>,
    /// Strategy callbacks cannot fail. The replay loop stops on this error.
    pub error: Option<anyhow::Error>,
}

impl Recorder {
    /// A charge asks for chart history and pays for its memory.
    pub fn new(data: &MarketData, units: &InstrumentDials, money_scale: Money, charge: Option<Charge<StoredRun>>) -> Self {
        let rows = data.rows();
        let chart = charge.map(|charge| ChartCapture {
            series: data.candles.iter().map(|_| InstrumentSeries { fast: Vec::with_capacity(rows), slow: Vec::with_capacity(rows),
                signals: Vec::with_capacity(rows), fills: Vec::new() }).collect(),
            equity: Vec::with_capacity(rows), charge,
        });
        Self { units: units.clone(), money_scale, bars_seen: 0, signals: 0, fills: 0, chart, error: None }
    }

    /// Once per timestamp, before the strategy acts.
    pub fn begin_bar(&mut self, orders: &OrderActions<'_>) {
        self.bars_seen += 1;
        if let Some(chart) = &mut self.chart {
            chart.equity.push(orders.portfolio().unwrap().account(0).unwrap().equity().unwrap() as f64 / self.money_scale as f64);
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

    pub fn fill(&mut self, update: &OrderUpdate, fill: Fill) {
        self.fills += 1;
        if self.error.is_some() { return; }
        let Some(chart) = &mut self.chart else { return };
        self.error = chart.push_fill(update.order.request.instrument.slot as usize, ChartFill {
            time: update.report.timestamp_ns / 1_000_000,
            side: if update.order.request.side == Side::Buy { "buy" } else { "sell" },
            price: fill.price_ticks as f64 * self.units.price_tick,
            quantity: fill.quantity_lots as f64 * self.units.quantity_lot,
            order_id: update.order.id.value(),
        }).context("Recording fills").err();
    }

    /// Every bar must have been recorded exactly once.
    pub fn is_complete(&self, rows: usize) -> bool {
        self.bars_seen == rows && self.chart.as_ref().is_none_or(|chart| chart.equity.len() == rows
            && chart.series.iter().all(|item| item.fast.len() == rows && item.slow.len() == rows && item.signals.len() == rows))
    }
}

impl ChartCapture {
    fn push_fill(&mut self, slot: usize, fill: ChartFill) -> Result<()> {
        let fills = &mut self.series[slot].fills;
        if fills.len() == fills.capacity() {
            // Both lists exist while the old one is copied, so charge the new one first.
            let old = fills.capacity();
            let new = (old * 2).max(4);
            self.charge.take(new * size_of::<ChartFill>())?;
            fills.reserve_exact(new - old);
            self.charge.give_back(old * size_of::<ChartFill>());
        }
        fills.push(fill);
        Ok(())
    }
}
