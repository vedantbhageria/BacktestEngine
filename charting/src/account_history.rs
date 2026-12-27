//! What the account was worth, and what it held, at every candle of a run.
//!
//! Equity and cash are noted once per candle. Holdings are added up from the
//! fills when somebody asks, so a run never copies them.

use anyhow::{Result, ensure};
use serde::{Serialize, Serializer};
use std::ops::Range;

/// `candle` counts from the start of the run and names the candle whose price
/// the fill used.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct RecordedFill {
    pub time: i64,
    #[serde(rename = "side", serialize_with = "side_name")]
    pub buy: bool,
    pub price: f64,
    pub quantity: f64,
    pub order_id: u64,
    pub candle: u32,
}

pub fn side(buy: bool) -> &'static str { if buy { "buy" } else { "sell" } }

fn side_name<S: Serializer>(buy: &bool, serializer: S) -> Result<S::Ok, S::Error> { serializer.serialize_str(side(*buy)) }

/// The account at the end of one candle.
#[derive(Debug, Serialize)]
pub struct Moment {
    pub equity: f64,
    pub cash: f64,
    pub holdings: Vec<Holding>,
    /// Why some holdings have no value.
    pub unpriced: Option<String>,
}

/// A negative quantity is short.
#[derive(Debug, Serialize)]
pub struct Holding { pub symbol: String, pub quantity: f64, pub value: Option<f64> }

#[derive(Debug, PartialEq)]
pub struct AccountHistory {
    /// Account value and cash at the end of each candle, after its fills.
    pub equity: Vec<f64>,
    pub cash: Vec<f64>,
    /// Each instrument's fills, oldest first.
    pub fills: Vec<Vec<RecordedFill>>,
    quantity_lot: f64,
}

impl AccountHistory {
    pub fn new(candles: usize, instruments: usize, quantity_lot: f64) -> Self {
        Self { equity: Vec::with_capacity(candles), cash: Vec::with_capacity(candles), fills: (0..instruments).map(|_| Vec::new()).collect(), quantity_lot }
    }

    /// Bytes that `new` allocates. Fill lists grow later.
    pub fn starting_bytes(candles: usize, instruments: usize) -> usize {
        candles * 2 * size_of::<f64>() + instruments * size_of::<Vec<RecordedFill>>()
    }

    pub fn allocated_bytes(&self) -> usize {
        (self.equity.capacity() + self.cash.capacity()) * size_of::<f64>() + self.fills.capacity() * size_of::<Vec<RecordedFill>>()
            + self.fills.iter().map(|fills| fills.capacity() * size_of::<RecordedFill>()).sum::<usize>()
    }

    pub fn fills_during(&self, slot: usize, candles: Range<usize>) -> &[RecordedFill] {
        let fills = &self.fills[slot];
        let before = |candle: usize| fills.partition_point(|fill| (fill.candle as usize) < candle);
        &fills[before(candles.start)..before(candles.end)]
    }

    /// The quantity of an instrument at the end of a candle.
    pub fn quantity(&self, slot: usize, candle: usize) -> f64 {
        // Whole lots, because adding thousands of decimal fractions drifts.
        let lots = self.fills_during(slot, 0..candle + 1).iter().map(|fill| {
            let lots = (fill.quantity / self.quantity_lot).round() as i64;
            if fill.buy { lots } else { -lots }
        }).sum::<i64>();
        lots as f64 * self.quantity_lot
    }

    /// `close` gives an instrument's closing price in that candle.
    pub fn at(&self, candle: usize, symbols: &[String], close: impl Fn(usize) -> Result<f64>) -> Result<Moment> {
        ensure!(candle < self.equity.len(), "That moment is outside this run");
        let (mut holdings, mut unpriced) = (Vec::new(), None);
        for (slot, symbol) in symbols.iter().enumerate() {
            let quantity = self.quantity(slot, candle);
            if quantity == 0.0 { continue; }
            let value = close(slot).map(|close| quantity * close).map_err(|error| unpriced = Some(format!("{symbol}: {error:#}"))).ok();
            holdings.push(Holding { symbol: symbol.clone(), quantity, value });
        }
        Ok(Moment { equity: self.equity[candle], cash: self.cash[candle], holdings, unpriced })
    }

    /// The equity curve as at most 514 points, numbered from the first candle.
    /// It keeps the highest and lowest value of each part, so peaks and
    /// drawdowns survive.
    pub fn curve(&self, candles: Range<usize>) -> Vec<(usize, f64)> {
        let equity = &self.equity[candles];
        let part = equity.len().div_ceil(256);
        let mut points = vec![(0, equity[0])];
        for (index, values) in equity.chunks(part).enumerate() {
            let min = values.iter().enumerate().min_by(|a, b| a.1.total_cmp(b.1)).unwrap();
            let max = values.iter().enumerate().max_by(|a, b| a.1.total_cmp(b.1)).unwrap();
            let mut extremes = [(index * part + min.0, *min.1), (index * part + max.0, *max.1)];
            extremes.sort_unstable_by_key(|point| point.0);
            points.extend(extremes);
        }
        points.push((equity.len() - 1, equity[equity.len() - 1]));
        points
    }
}
