//! Basic incremental indicators and functions over contiguous lookback arrays.
//!
//! Functions consume observations in chronological order and expect finite market
//! data. `None` represents an indicator that is warming up or mathematically
//! undefined. Market-data-only calculations are independent of portfolio state.

use crate::history::{Bar, BarHistory, RingBuffer};
use std::num::NonZeroUsize;

/// Incremental EMA seeded by the first observation. Every following observation
/// has the fixed smoothing factor 2 / (period + 1), including historical replay.
#[derive(Debug, Clone)]
pub struct Ema {
    alpha: f64,
    value: Option<f64>,
}

impl Ema {
    pub fn new(period: NonZeroUsize) -> Self {
        Self { alpha: 2.0 / (period.get() as f64 + 1.0), value: None }
    }

    #[inline]
    pub fn update(&mut self, price: f64) -> f64 {
        let value = match self.value {
            Some(previous) => previous + (price - previous) * self.alpha,
            None => price,
        };
        self.value = Some(value);
        value
    }

    #[inline]
    pub fn value(&self) -> Option<f64> { self.value }

    #[inline]
    pub fn alpha(&self) -> f64 { self.alpha }
}

/// Constant-time rolling simple moving average with a fixed observation count.
#[derive(Debug, Clone)]
pub struct Sma {
    values: RingBuffer<f64>,
    sum: f64,
}

impl Sma {
    pub fn new(period: NonZeroUsize) -> Self {
        Self { values: RingBuffer::new(period), sum: 0.0 }
    }

    #[inline]
    pub fn update(&mut self, price: f64) -> Option<f64> {
        if let Some(removed) = self.values.push(price) { self.sum -= removed; }
        self.sum += price;
        self.value()
    }

    #[inline]
    pub fn value(&self) -> Option<f64> {
        (self.values.len() == self.values.capacity()).then(|| self.sum / self.values.capacity() as f64)
    }
}

/// Wilder's smoothing initializes with a simple average of `period` samples,
/// then uses alpha = 1 / period for subsequent observations.
#[derive(Debug, Clone)]
struct WilderAverage {
    period: usize,
    alpha: f64,
    count: usize,
    average: f64,
}

impl WilderAverage {
    fn new(period: NonZeroUsize) -> Self {
        Self { period: period.get(), alpha: 1.0 / period.get() as f64, count: 0, average: 0.0 }
    }

    #[inline]
    fn update(&mut self, observation: f64) -> Option<f64> {
        if self.count < self.period {
            self.average += observation * self.alpha;
            self.count += 1;
        } else {
            self.average += (observation - self.average) * self.alpha;
        }
        self.value()
    }

    #[inline]
    fn value(&self) -> Option<f64> {
        (self.count == self.period).then_some(self.average)
    }
}

/// Incremental Wilder RSI. Its first value is available after `period` price
/// changes, requiring `period + 1` price observations.
#[derive(Debug, Clone)]
pub struct Rsi {
    previous: Option<f64>,
    gain: WilderAverage,
    loss: WilderAverage,
    value: Option<f64>,
}

impl Rsi {
    pub fn new(period: NonZeroUsize) -> Self {
        Self { previous: None, gain: WilderAverage::new(period), loss: WilderAverage::new(period), value: None }
    }

    #[inline]
    pub fn update(&mut self, price: f64) -> Option<f64> {
        let Some(previous) = self.previous.replace(price) else { return None; };
        let change = price - previous;
        let gain = self.gain.update(change.max(0.0));
        let loss = self.loss.update((-change).max(0.0));
        self.value = match (gain, loss) {
            (Some(gain), Some(loss)) => {
                let total = gain + loss;
                Some(if total == 0.0 { 50.0 } else { 100.0 * gain / total })
            }
            _ => None,
        };
        self.value
    }

    #[inline]
    pub fn value(&self) -> Option<f64> { self.value }
}

/// Wilder ATR over completed OHLCV bars, including inter-bar price gaps.
/// The first true range is the first bar's high minus its low.
#[derive(Debug, Clone)]
pub struct Atr {
    previous_close: Option<f64>,
    average: WilderAverage,
}

impl Atr {
    pub fn new(period: NonZeroUsize) -> Self {
        Self { previous_close: None, average: WilderAverage::new(period) }
    }

    #[inline]
    pub fn update(&mut self, bar: &Bar) -> Option<f64> {
        let mut range = bar.high - bar.low;
        if let Some(previous) = self.previous_close.replace(bar.close) {
            range = range.max((bar.high - previous).abs()).max((bar.low - previous).abs());
        }
        self.average.update(range)
    }

    #[inline]
    pub fn value(&self) -> Option<f64> { self.average.value() }
}

#[inline]
fn tail(values: &[f64], period: NonZeroUsize) -> Option<&[f64]> {
    Some(&values[values.len().checked_sub(period.get())?..])
}

/// Reference SMA calculation over a contiguous history window.
#[inline]
pub fn simple_moving_average(values: &[f64], period: NonZeroUsize) -> Option<f64> {
    let window = tail(values, period)?;
    Some(window.iter().sum::<f64>() / period.get() as f64)
}

/// A customizable weighted dot product, with weights ordered oldest to newest.
/// This is a contiguous-array computation suitable for a future SIMD kernel.
#[inline]
pub fn weighted_sum(values: &[f64], weights: &[f64]) -> Option<f64> {
    let period = NonZeroUsize::new(weights.len())?;
    let window = tail(values, period)?;
    Some(window.iter().zip(weights).map(|(value, weight)| value * weight).sum())
}

/// Linearly weighted moving average. The newest observation has weight `period`.
#[inline]
pub fn weighted_moving_average(values: &[f64], period: NonZeroUsize) -> Option<f64> {
    let window = tail(values, period)?;
    let weighted: f64 = window.iter().enumerate().map(|(i, value)| (i + 1) as f64 * value).sum();
    let n = period.get() as f64;
    Some(weighted / (n * (n + 1.0) * 0.5))
}

#[inline]
pub fn highest(values: &[f64], period: NonZeroUsize) -> Option<f64> {
    Some(tail(values, period)?.iter().copied().fold(f64::NEG_INFINITY, f64::max))
}

#[inline]
pub fn lowest(values: &[f64], period: NonZeroUsize) -> Option<f64> {
    Some(tail(values, period)?.iter().copied().fold(f64::INFINITY, f64::min))
}

/// Percentage rate of change over `period` intervals; a zero starting price is undefined.
#[inline]
pub fn rate_of_change(values: &[f64], period: NonZeroUsize) -> Option<f64> {
    let past_index = values.len().checked_sub(period.get())?.checked_sub(1)?;
    let past = values[past_index];
    if past == 0.0 { return None; }
    Some((values.last()? / past - 1.0) * 100.0)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BollingerBands {
    pub middle: f64,
    pub upper: f64,
    pub lower: f64,
}

/// Bollinger bands using population standard deviation of the rolling window.
pub fn bollinger_bands(values: &[f64], period: NonZeroUsize, deviations: f64) -> Option<BollingerBands> {
    if !deviations.is_finite() || deviations < 0.0 { return None; }
    let window = tail(values, period)?;
    let middle = window.iter().sum::<f64>() / period.get() as f64;
    // The centered two-pass variance is stable for price series with large
    // magnitudes and relatively small price movements.
    let variance = window.iter().map(|value| {
        let delta = value - middle;
        delta * delta
    }).sum::<f64>() / period.get() as f64;
    let width = deviations * variance.sqrt();
    Some(BollingerBands { middle, upper: middle + width, lower: middle - width })
}

/// Rolling volume-weighted average of bar typical prices (H + L + C) / 3.
/// This is a bar-derived estimate; an exact trade-level VWAP uses actual trades.
pub fn bar_vwap(history: &BarHistory, period: NonZeroUsize) -> Option<f64> {
    let high = tail(history.high(), period)?;
    let low = tail(history.low(), period)?;
    let close = tail(history.close(), period)?;
    let volume = tail(history.volume(), period)?;
    let mut price_volume = 0.0;
    let mut total_volume = 0.0;
    for (((high, low), close), volume) in high.iter().zip(low).zip(close).zip(volume) {
        price_volume += (high + low + close) / 3.0 * volume;
        total_volume += volume;
    }
    (total_volume > 0.0).then(|| price_volume / total_volume)
}

/// True when the left series moves from at or below the right series to above it.
pub fn cross_above(left: &[f64], right: &[f64]) -> Option<bool> {
    if left.len() != right.len() { return None; }
    let i = left.len().checked_sub(2)?;
    let j = i + 1;
    Some(left[i] <= right[i] && left[j] > right[j])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(value: usize) -> NonZeroUsize { NonZeroUsize::new(value).unwrap() }

    fn close_enough(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-10, "actual {actual}, expected {expected}");
    }

    #[test]
    fn ema_matches_the_weighted_history() {
        let mut ema = Ema::new(n(3));
        assert_eq!(ema.value(), None);
        assert_eq!(ema.alpha(), 0.5);
        assert_eq!(ema.update(10.0), 10.0);
        assert_eq!(ema.update(12.0), 11.0);
        assert_eq!(ema.update(14.0), 12.5);
        assert_eq!(ema.update(8.0), 10.25);
        assert_eq!(ema.value(), Some(10.25));
    }

    #[test]
    fn incremental_sma_matches_the_contiguous_history_window() {
        let mut sma = Sma::new(n(3));
        let mut ring = RingBuffer::new(n(3));
        for price in [10.0, 12.0, 14.0, 8.0, 22.0, 30.0, 4.0] {
            ring.push(price);
            assert_eq!(sma.update(price), simple_moving_average(ring.as_slice(), n(3)));
        }
    }

    #[test]
    fn rsi_warmup_and_wilder_updates() {
        let mut rsi = Rsi::new(n(2));
        assert_eq!(rsi.update(10.0), None);
        assert_eq!(rsi.update(12.0), None);
        close_enough(rsi.update(11.0).unwrap(), 200.0 / 3.0);
        close_enough(rsi.update(13.0).unwrap(), 150.0 / 1.75);

        let mut flat = Rsi::new(n(2));
        for _ in 0..2 { assert_eq!(flat.update(10.0), None); }
        assert_eq!(flat.update(10.0), Some(50.0));
    }

    fn bar(timestamp: i64, low: f64, high: f64, close: f64, volume: f64) -> Bar {
        Bar { timestamp_ns: timestamp, open: close, high, low, close, volume }
    }

    #[test]
    fn atr_accounts_for_inter_bar_gaps() {
        let mut atr = Atr::new(n(3));
        assert_eq!(atr.update(&bar(1, 9.0, 11.0, 10.0, 1.0)), None);
        assert_eq!(atr.update(&bar(2, 12.0, 13.0, 13.0, 1.0)), None);
        close_enough(atr.update(&bar(3, 9.0, 12.0, 10.0, 1.0)).unwrap(), 3.0);
        close_enough(atr.update(&bar(4, 9.0, 11.0, 10.0, 1.0)).unwrap(), 8.0 / 3.0);
    }

    #[test]
    fn window_functions_respect_lookback_and_warmup() {
        let history = [1.0, 2.0, 3.0, 4.0];
        assert_eq!(simple_moving_average(&history, n(3)), Some(3.0));
        assert_eq!(highest(&history, n(3)), Some(4.0));
        assert_eq!(lowest(&history, n(3)), Some(2.0));
        assert_eq!(weighted_sum(&history, &[0.5, 2.0]), Some(9.5));
        close_enough(weighted_moving_average(&history, n(3)).unwrap(), 20.0 / 6.0);
        close_enough(rate_of_change(&history, n(2)).unwrap(), 100.0);
        assert_eq!(highest(&history, n(5)), None);
        assert_eq!(rate_of_change(&history, n(4)), None);
        assert_eq!(weighted_sum(&history, &[]), None);
        assert_eq!(rate_of_change(&[0.0, 1.0], n(1)), None);
        assert_eq!(cross_above(&[1.0, 3.0], &[2.0, 2.0]), Some(true));
        assert_eq!(cross_above(&[1.0], &[2.0, 2.0]), None);
    }

    #[test]
    fn bollinger_bands_and_bar_vwap() {
        let bands = bollinger_bands(&[1.0, 3.0], n(2), 2.0).unwrap();
        assert_eq!(bands, BollingerBands { middle: 2.0, upper: 4.0, lower: 0.0 });
        let mut history = BarHistory::new(n(2));
        history.push(bar(1, 9.0, 11.0, 10.0, 1.0));
        history.push(bar(2, 19.0, 21.0, 20.0, 3.0));
        assert_eq!(bar_vwap(&history, n(2)), Some(17.5));
        history.push(bar(3, 29.0, 31.0, 30.0, 0.0));
        assert_eq!(bar_vwap(&history, n(2)), Some(20.0));
        assert_eq!(bar_vwap(&history, n(1)), None);
    }

    #[test]
    fn replay_to_live_transition_retains_indicator_state() {
        let observations = [100.0, 102.0, 99.0, 105.0, 106.0, 101.0];
        let mut uninterrupted = Ema::new(n(3));
        let expected: Vec<f64> = observations.into_iter().map(|price| uninterrupted.update(price)).collect();
        let mut switched = Ema::new(n(3));
        let mut outputs = Vec::new();
        for price in &observations[..3] { outputs.push(switched.update(*price)); }
        // The event source can change here; the same indicator state continues.
        for price in &observations[3..] { outputs.push(switched.update(*price)); }
        assert_eq!(outputs, expected);
    }
}
