//! One rolling window that always calculates every statistic, written by hand.
//! The benchmark compares it with the windows that the engine's plan builds.

use backtest_engine::history::{Bar, BarHistory};
use backtest_engine::indicators::{BollingerBands, rate_of_change};
use backtest_engine::rolling::{Extrema, REBASE_INTERVAL, RollingExtrema};
use std::num::NonZeroUsize;

/// Outputs for a group of indicators sharing the same bar lookback.
#[derive(Debug, Clone, Copy)]
pub struct RollingBarValues {
    pub bands: Option<BollingerBands>,
    pub weighted_average: Option<f64>,
    pub extrema: Option<Extrema>,
    pub rate_of_change: Option<f64>,
    pub vwap: Option<f64>,
}

/// Fused state for a strategy that needs all of these rolling calculations at
/// one period. The OHLCV history also supplies outgoing observations, avoiding
/// separate mirrored rings for weighted average, variance and VWAP.
#[derive(Debug, Clone)]
pub struct RollingBarIndicators {
    history: BarHistory,
    period: NonZeroUsize,
    extrema: RollingExtrema,
    alpha: f64,
    denominator: f64,
    deviations: f64,
    sum: f64,
    weighted: f64,
    mean: f64,
    m2: f64,
    price_volume: f64,
    volume: f64,
    positive_count: usize,
    replacements: usize,
}

impl RollingBarIndicators {
    pub fn new(period: NonZeroUsize, deviations: f64) -> Option<Self> {
        if !deviations.is_finite() || deviations < 0.0 { return None; }
        let capacity = NonZeroUsize::new(period.get().checked_add(1)?)?;
        let count = period.get() as f64;
        Some(Self { history: BarHistory::new(capacity), period, extrema: RollingExtrema::new(period),
                    alpha: 1.0 / count, denominator: count * (count + 1.0) * 0.5, deviations,
                    sum: 0.0, weighted: 0.0, mean: 0.0, m2: 0.0, price_volume: 0.0, volume: 0.0,
                    positive_count: 0, replacements: 0 })
    }

    #[inline]
    pub fn history(&self) -> &BarHistory { &self.history }

    fn rebase(&mut self) {
        let start = self.history.len() - self.period.get();
        let closes = &self.history.close()[start..];
        let highs = &self.history.high()[start..];
        let lows = &self.history.low()[start..];
        let volumes = &self.history.volume()[start..];
        self.sum = 0.0;
        self.weighted = 0.0;
        self.price_volume = 0.0;
        self.volume = 0.0;
        for (i, (((&close, &high), &low), &volume)) in closes.iter().zip(highs).zip(lows).zip(volumes).enumerate() {
            self.sum += close;
            self.weighted += (i + 1) as f64 * close;
            self.price_volume += (high + low + close) / 3.0 * volume;
            self.volume += volume;
        }
        self.mean = self.sum / self.period.get() as f64;
        self.m2 = closes.iter().map(|value| { let delta = value - self.mean; delta * delta }).sum();
        self.replacements = 0;
    }

    #[inline]
    pub fn update(&mut self, bar: Bar) -> RollingBarValues {
        let price_volume = (bar.high + bar.low + bar.close) / 3.0 * bar.volume;
        let count = self.history.len();
        if let Some(old_index) = count.checked_sub(self.period.get()) {
            let previous = self.history.close()[old_index];
            let old_volume = self.history.volume()[old_index];
            let old_price_volume = (self.history.high()[old_index] + self.history.low()[old_index] + previous) / 3.0 * old_volume;
            let difference = bar.close - previous;
            let previous_mean = self.mean;
            self.weighted += self.period.get() as f64 * bar.close - self.sum;
            self.sum += difference;
            self.mean += difference * self.alpha;
            self.m2 += difference * ((bar.close - self.mean) + (previous - previous_mean));
            self.price_volume -= old_price_volume;
            self.volume -= old_volume;
            self.positive_count -= usize::from(old_volume > 0.0);
            self.replacements += 1;
        } else {
            self.sum += bar.close;
            self.weighted += (count + 1) as f64 * bar.close;
            let delta = bar.close - self.mean;
            self.mean += delta / (count + 1) as f64;
            self.m2 += delta * (bar.close - self.mean);
        }
        self.price_volume += price_volume;
        self.volume += bar.volume;
        self.positive_count += usize::from(bar.volume > 0.0);
        self.history.push(bar);
        if self.replacements == REBASE_INTERVAL { self.rebase(); }
        if self.positive_count == 0 { self.price_volume = 0.0; self.volume = 0.0; }
        let extrema = self.extrema.update(bar.high, bar.low);
        let ready = self.history.len() >= self.period.get();
        let bands = ready.then(|| {
            let width = self.deviations * (self.m2.max(0.0) / self.period.get() as f64).sqrt();
            BollingerBands { middle: self.mean, upper: self.mean + width, lower: self.mean - width }
        });
        RollingBarValues { bands, weighted_average: ready.then(|| self.weighted / self.denominator), extrema,
                           rate_of_change: rate_of_change(self.history.close(), self.period),
                           vwap: (ready && self.positive_count > 0 && self.volume > 0.0).then(|| self.price_volume / self.volume) }
    }
}
