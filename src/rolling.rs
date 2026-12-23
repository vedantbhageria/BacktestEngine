//! Incremental lookback calculations with bounded, preallocated state.

use crate::history::{Bar, BarHistory, RingBuffer};
use crate::indicators::{BollingerBands, rate_of_change};
use std::collections::VecDeque;
use std::num::NonZeroUsize;

// Periodic rebuilding from the small rolling window bounds accumulated
// floating-point drift while retaining constant amortized update work.
const REBASE_INTERVAL: usize = 1024;

/// Linear weighted moving average, with weights 1 through `period`.
#[derive(Debug, Clone)]
pub struct WeightedMovingAverage {
    values: RingBuffer<f64>,
    sum: f64,
    weighted: f64,
    denominator: f64,
    replacements: usize,
}

impl WeightedMovingAverage {
    pub fn new(period: NonZeroUsize) -> Self {
        let n = period.get() as f64;
        Self { values: RingBuffer::new(period), sum: 0.0, weighted: 0.0,
               denominator: n * (n + 1.0) * 0.5, replacements: 0 }
    }

    #[inline]
    pub fn update(&mut self, price: f64) -> Option<f64> {
        let evicted = self.values.push(price);
        if let Some(old) = evicted {
            // All retained values move down one weight. The removed oldest
            // value loses its weight of one as part of the previous sum.
            self.weighted += self.values.capacity() as f64 * price - self.sum;
            self.sum += price - old;
            self.replacements += 1;
            if self.replacements == REBASE_INTERVAL {
                self.sum = self.values.as_slice().iter().sum();
                self.weighted = self.values.as_slice().iter().enumerate()
                    .map(|(i, value)| (i + 1) as f64 * value).sum();
                self.replacements = 0;
            }
        } else {
            self.sum += price;
            self.weighted += self.values.len() as f64 * price;
        }
        self.value()
    }

    #[inline]
    pub fn value(&self) -> Option<f64> {
        (self.values.len() == self.values.capacity()).then(|| self.weighted / self.denominator)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Extrema {
    pub highest: f64,
    pub lowest: f64,
}

#[derive(Debug, Clone, Copy)]
pub enum ExtremeKind { Highest, Lowest }

/// A single rolling extremum for plans that request only one of high or low.
#[derive(Debug, Clone)]
pub struct RollingExtreme {
    period: usize,
    next_index: u64,
    kind: ExtremeKind,
    candidates: VecDeque<(u64, f64)>,
}

impl RollingExtreme {
    pub fn new(period: NonZeroUsize, kind: ExtremeKind) -> Self {
        Self { period: period.get(), next_index: 0, kind, candidates: VecDeque::with_capacity(period.get()) }
    }

    #[inline]
    pub fn update(&mut self, value: f64) -> Option<f64> {
        let index = self.next_index;
        self.next_index += 1;
        if let Some(expired) = index.checked_sub(self.period as u64) {
            // Observation indices advance by exactly one, so at most one
            // previously retained candidate expires on an update.
            if self.candidates.front().is_some_and(|&(i, _)| i <= expired) { self.candidates.pop_front(); }
        }
        while self.candidates.back().is_some_and(|&(_, previous)| match self.kind {
            ExtremeKind::Highest => previous <= value,
            ExtremeKind::Lowest => previous >= value,
        }) { self.candidates.pop_back(); }
        self.candidates.push_back((index, value));
        if self.next_index < self.period as u64 { None } else { self.candidates.front().map(|&(_, value)| value) }
    }
}

/// Monotone queues keep only extrema candidates, each inserted and removed at
/// most once. The queues expire values by observation index rather than time.
#[derive(Debug, Clone)]
pub struct RollingExtrema {
    period: usize,
    next_index: u64,
    highs: VecDeque<(u64, f64)>,
    lows: VecDeque<(u64, f64)>,
}

impl RollingExtrema {
    pub fn new(period: NonZeroUsize) -> Self {
        Self { period: period.get(), next_index: 0, highs: VecDeque::with_capacity(period.get()),
               lows: VecDeque::with_capacity(period.get()) }
    }

    #[inline]
    pub fn update(&mut self, high: f64, low: f64) -> Option<Extrema> {
        let index = self.next_index;
        self.next_index += 1;
        if let Some(expired) = index.checked_sub(self.period as u64) {
            if self.highs.front().is_some_and(|&(i, _)| i <= expired) { self.highs.pop_front(); }
            if self.lows.front().is_some_and(|&(i, _)| i <= expired) { self.lows.pop_front(); }
        }
        while self.highs.back().is_some_and(|&(_, value)| value <= high) { self.highs.pop_back(); }
        while self.lows.back().is_some_and(|&(_, value)| value >= low) { self.lows.pop_back(); }
        self.highs.push_back((index, high));
        self.lows.push_back((index, low));
        self.value()
    }

    #[inline]
    pub fn value(&self) -> Option<Extrema> {
        if self.next_index < self.period as u64 { return None; }
        Some(Extrema { highest: self.highs.front()?.1, lowest: self.lows.front()?.1 })
    }
}

/// Rolling population variance and mean, using Welford initialization and a
/// centered replacement update to avoid cancellation in sum-of-squares formulas.
#[derive(Debug, Clone)]
pub struct RollingBollingerBands {
    values: RingBuffer<f64>,
    mean: f64,
    m2: f64,
    deviations: f64,
    replacements: usize,
}

impl RollingBollingerBands {
    pub fn new(period: NonZeroUsize, deviations: f64) -> Option<Self> {
        if !deviations.is_finite() || deviations < 0.0 { return None; }
        Some(Self { values: RingBuffer::new(period), mean: 0.0, m2: 0.0, deviations, replacements: 0 })
    }

    #[inline]
    pub fn update(&mut self, price: f64) -> Option<BollingerBands> {
        let evicted = self.values.push(price);
        if let Some(old) = evicted {
            let previous_mean = self.mean;
            let difference = price - old;
            self.mean += difference / self.values.capacity() as f64;
            self.m2 += difference * ((price - self.mean) + (old - previous_mean));
            self.replacements += 1;
            if self.replacements == REBASE_INTERVAL {
                let window = self.values.as_slice();
                self.mean = window.iter().sum::<f64>() / window.len() as f64;
                self.m2 = window.iter().map(|value| {
                    let delta = value - self.mean;
                    delta * delta
                }).sum();
                self.replacements = 0;
            }
        } else {
            let delta = price - self.mean;
            self.mean += delta / self.values.len() as f64;
            self.m2 += delta * (price - self.mean);
        }
        self.value()
    }

    #[inline]
    pub fn value(&self) -> Option<BollingerBands> {
        if self.values.len() != self.values.capacity() { return None; }
        let width = self.deviations * (self.m2.max(0.0) / self.values.capacity() as f64).sqrt();
        Some(BollingerBands { middle: self.mean, upper: self.mean + width, lower: self.mean - width })
    }
}

/// Rolling bar-derived VWAP, retaining the same typical-price definition as
/// `bar_vwap`. A zero-volume window has no defined VWAP.
#[derive(Debug, Clone)]
pub struct RollingBarVwap {
    values: RingBuffer<(f64, f64)>,
    price_volume: f64,
    volume: f64,
    positive_count: usize,
    replacements: usize,
}

impl RollingBarVwap {
    pub fn new(period: NonZeroUsize) -> Self {
        Self { values: RingBuffer::new(period), price_volume: 0.0, volume: 0.0,
               positive_count: 0, replacements: 0 }
    }

    #[inline]
    pub fn update(&mut self, bar: &Bar) -> Option<f64> {
        let value = ((bar.high + bar.low + bar.close) / 3.0 * bar.volume, bar.volume);
        if let Some((old_pv, old_volume)) = self.values.push(value) {
            self.price_volume -= old_pv;
            self.volume -= old_volume;
            self.positive_count -= usize::from(old_volume > 0.0);
            self.replacements += 1;
        }
        self.price_volume += value.0;
        self.volume += value.1;
        self.positive_count += usize::from(value.1 > 0.0);
        if self.positive_count == 0 {
            self.price_volume = 0.0;
            self.volume = 0.0;
        } else if self.replacements == REBASE_INTERVAL {
            (self.price_volume, self.volume) = self.values.as_slice().iter()
                .fold((0.0, 0.0), |(pv, volume), (next_pv, next_volume)| (pv + next_pv, volume + next_volume));
        }
        if self.replacements == REBASE_INTERVAL { self.replacements = 0; }
        self.value()
    }

    #[inline]
    pub fn value(&self) -> Option<f64> {
        (self.values.len() == self.values.capacity() && self.positive_count > 0 && self.volume > 0.0)
            .then(|| self.price_volume / self.volume)
    }
}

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

/// Market-dependent rolling quantities that can share one historical window.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowRequirements {
    pub mean: bool,
    pub variance: bool,
    pub weighted: bool,
    pub highest: bool,
    pub lowest: bool,
    pub rate_of_change: bool,
    pub vwap: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct SharedWindowValues {
    pub sma: Option<f64>,
    pub weighted_average: Option<f64>,
    pub highest: Option<f64>,
    pub lowest: Option<f64>,
    pub rate_of_change: Option<f64>,
    pub standard_deviation: Option<f64>,
    pub vwap: Option<f64>,
}

impl SharedWindowValues {
    pub fn bands(self, deviations: f64) -> Option<BollingerBands> {
        let middle = self.sma?;
        let width = self.standard_deviation? * deviations;
        Some(BollingerBands { middle, upper: middle + width, lower: middle - width })
    }
}

enum WindowExtrema {
    None,
    High(RollingExtreme),
    Low(RollingExtreme),
    Both(RollingExtrema),
}

/// Compiled rolling quantities for a shared, externally maintained bar history.
/// The caller appends exactly one bar before every update. The history must have
/// capacity for at least period + 1 bars so the outgoing observation is available.
/// Only statistics selected in the window requirements are maintained.
pub struct SharedRollingWindow {
    period: NonZeroUsize,
    requirements: WindowRequirements,
    extrema: WindowExtrema,
    alpha: f64,
    denominator: f64,
    sum: f64,
    weighted: f64,
    mean: f64,
    m2: f64,
    price_volume: f64,
    volume: f64,
    positive_count: usize,
    replacements: usize,
    all_statistics: bool,
}

impl SharedRollingWindow {
    pub fn new(period: NonZeroUsize, requirements: WindowRequirements) -> Self {
        let count = period.get() as f64;
        let extrema = match (requirements.highest, requirements.lowest) {
            (true, true) => WindowExtrema::Both(RollingExtrema::new(period)),
            (true, false) => WindowExtrema::High(RollingExtreme::new(period, ExtremeKind::Highest)),
            (false, true) => WindowExtrema::Low(RollingExtreme::new(period, ExtremeKind::Lowest)),
            (false, false) => WindowExtrema::None,
        };
        let all_statistics = requirements.mean && requirements.variance && requirements.weighted && requirements.highest &&
            requirements.lowest && requirements.rate_of_change && requirements.vwap;
        Self { period, requirements, extrema, alpha: 1.0 / count, denominator: count * (count + 1.0) * 0.5,
               sum: 0.0, weighted: 0.0, mean: 0.0, m2: 0.0, price_volume: 0.0, volume: 0.0,
               positive_count: 0, replacements: 0, all_statistics }
    }

    #[inline]
    fn needs_price_stats(&self) -> bool {
        self.requirements.mean || self.requirements.variance || self.requirements.weighted
    }

    fn rebase(&mut self, history: &BarHistory) {
        let start = history.len() - self.period.get();
        if self.needs_price_stats() {
            let closes = &history.close()[start..];
            self.sum = closes.iter().sum();
            if self.requirements.weighted {
                self.weighted = closes.iter().enumerate().map(|(i, value)| (i + 1) as f64 * value).sum();
            }
            if self.requirements.variance {
                self.mean = self.sum / closes.len() as f64;
                self.m2 = closes.iter().map(|value| { let delta = value - self.mean; delta * delta }).sum();
            }
        }
        if self.requirements.vwap {
            let highs = &history.high()[start..];
            let lows = &history.low()[start..];
            let closes = &history.close()[start..];
            let volumes = &history.volume()[start..];
            self.price_volume = 0.0;
            self.volume = 0.0;
            for (((&high, &low), &close), &volume) in highs.iter().zip(lows).zip(closes).zip(volumes) {
                self.price_volume += (high + low + close) / 3.0 * volume;
                self.volume += volume;
            }
        }
        self.replacements = 0;
    }

    #[inline]
    pub fn update(&mut self, bar: &Bar, history: &BarHistory) -> SharedWindowValues {
        // A complete window has no per-bar checks for individual statistics.
        // Partial selections use the same formulas and skip unrequested work.
        if self.all_statistics {
            self.update_inner::<true>(bar, history)
        } else {
            self.update_inner::<false>(bar, history)
        }
    }

    #[inline]
    fn update_inner<const FULL: bool>(&mut self, bar: &Bar, history: &BarHistory) -> SharedWindowValues {
        let count = history.len();
        debug_assert!(history.capacity() > self.period.get() && count > 0);
        let outgoing = count.checked_sub(self.period.get() + 1);
        let ready = count >= self.period.get();

        if FULL || self.needs_price_stats() {
            if let Some(old_index) = outgoing {
                let previous = history.close()[old_index];
                let difference = bar.close - previous;
                if FULL || self.requirements.weighted {
                    self.weighted += self.period.get() as f64 * bar.close - self.sum;
                }
                self.sum += difference;
                if FULL || self.requirements.variance {
                    let previous_mean = self.mean;
                    self.mean += difference * self.alpha;
                    self.m2 += difference * ((bar.close - self.mean) + (previous - previous_mean));
                }
            } else {
                self.sum += bar.close;
                if FULL || self.requirements.weighted { self.weighted += count as f64 * bar.close; }
                if FULL || self.requirements.variance {
                    let delta = bar.close - self.mean;
                    self.mean += delta / count as f64;
                    self.m2 += delta * (bar.close - self.mean);
                }
            }
        }
        if FULL || self.requirements.vwap {
            if let Some(old_index) = outgoing {
                let old_volume = history.volume()[old_index];
                self.price_volume -= (history.high()[old_index] + history.low()[old_index] + history.close()[old_index]) / 3.0 * old_volume;
                self.volume -= old_volume;
                self.positive_count -= usize::from(old_volume > 0.0);
            }
            self.price_volume += (bar.high + bar.low + bar.close) / 3.0 * bar.volume;
            self.volume += bar.volume;
            self.positive_count += usize::from(bar.volume > 0.0);
            if self.positive_count == 0 { self.price_volume = 0.0; self.volume = 0.0; }
        }
        if outgoing.is_some() && (FULL || self.needs_price_stats() || self.requirements.vwap) {
            self.replacements += 1;
            if self.replacements == REBASE_INTERVAL { self.rebase(history); }
        }
        let (highest, lowest) = match &mut self.extrema {
            WindowExtrema::None => (None, None),
            WindowExtrema::High(state) => (state.update(bar.high), None),
            WindowExtrema::Low(state) => (None, state.update(bar.low)),
            WindowExtrema::Both(state) => {
                let values = state.update(bar.high, bar.low);
                (values.map(|value| value.highest), values.map(|value| value.lowest))
            }
        };
        SharedWindowValues {
            sma: (ready && (FULL || self.requirements.mean || self.requirements.variance))
                .then(|| if FULL || self.requirements.variance { self.mean } else { self.sum * self.alpha }),
            weighted_average: (ready && (FULL || self.requirements.weighted)).then(|| self.weighted / self.denominator),
            highest,
            lowest,
            rate_of_change: if FULL || self.requirements.rate_of_change { rate_of_change(history.close(), self.period) } else { None },
            standard_deviation: (ready && (FULL || self.requirements.variance)).then(|| (self.m2.max(0.0) / self.period.get() as f64).sqrt()),
            vwap: (ready && (FULL || self.requirements.vwap) && self.positive_count > 0 && self.volume > 0.0).then(|| self.price_volume / self.volume),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::BarHistory;
    use crate::indicators::{bar_vwap, bollinger_bands, highest, lowest, weighted_moving_average};

    fn n(value: usize) -> NonZeroUsize { NonZeroUsize::new(value).unwrap() }

    fn compare(actual: Option<f64>, expected: Option<f64>) {
        match (actual, expected) {
            (Some(a), Some(b)) => assert!((a - b).abs() <= 1e-10 * b.abs().max(1.0), "actual {a}, expected {b}"),
            (None, None) => {},
            _ => panic!("Indicator warmup differed: {actual:?}, {expected:?}"),
        }
    }

    #[test]
    fn rolling_matches_window_functions_through_wraparound_and_rebases() {
        let period = n(100);
        let mut history = BarHistory::new(period);
        let mut weighted = WeightedMovingAverage::new(period);
        let mut extrema = RollingExtrema::new(period);
        let mut bollinger = RollingBollingerBands::new(period, 2.0).unwrap();
        let mut vwap = RollingBarVwap::new(period);
        let mut fused = RollingBarIndicators::new(period, 2.0).unwrap();
        for i in 0..5000 {
            let close = 95_000.0 + (i % 23) as f64 * 0.01 - (i % 7) as f64 * 0.02;
            let bar = Bar { timestamp_ns: i, open: close, high: close + 0.02, low: close - 0.02,
                            close, volume: if i % 113 < 5 { 0.0 } else { (i % 17) as f64 + 0.1 } };
            history.push(bar);
            compare(weighted.update(close), weighted_moving_average(history.close(), period));
            let range = extrema.update(bar.high, bar.low);
            compare(range.map(|x| x.highest), highest(history.high(), period));
            compare(range.map(|x| x.lowest), lowest(history.low(), period));
            let actual = bollinger.update(close);
            let expected = bollinger_bands(history.close(), period, 2.0);
            compare(actual.map(|x| x.middle), expected.map(|x| x.middle));
            compare(actual.map(|x| x.upper), expected.map(|x| x.upper));
            compare(actual.map(|x| x.lower), expected.map(|x| x.lower));
            compare(vwap.update(&bar), bar_vwap(&history, period));
            let combined = fused.update(bar);
            compare(combined.weighted_average, weighted_moving_average(history.close(), period));
            compare(combined.extrema.map(|x| x.highest), highest(history.high(), period));
            compare(combined.extrema.map(|x| x.lowest), lowest(history.low(), period));
            compare(combined.bands.map(|x| x.middle), expected.map(|x| x.middle));
            compare(combined.bands.map(|x| x.upper), expected.map(|x| x.upper));
            compare(combined.bands.map(|x| x.lower), expected.map(|x| x.lower));
            compare(combined.vwap, bar_vwap(&history, period));
            compare(combined.rate_of_change, rate_of_change(fused.history().close(), period));
        }
    }

    #[test]
    fn one_observation_and_zero_volume_windows() {
        let mut weighted = WeightedMovingAverage::new(n(1));
        let mut extrema = RollingExtrema::new(n(1));
        let mut bollinger = RollingBollingerBands::new(n(1), 2.0).unwrap();
        assert_eq!(weighted.update(12.0), Some(12.0));
        assert_eq!(extrema.update(13.0, 11.0), Some(Extrema { highest: 13.0, lowest: 11.0 }));
        assert_eq!(bollinger.update(12.0), Some(BollingerBands { middle: 12.0, upper: 12.0, lower: 12.0 }));
        assert_eq!(bollinger.update(17.0), Some(BollingerBands { middle: 17.0, upper: 17.0, lower: 17.0 }));
        let mut vwap = RollingBarVwap::new(n(2));
        let mut bar = Bar { timestamp_ns: 0, open: 1.0, high: 1.0, low: 1.0, close: 1.0, volume: 0.1 };
        assert_eq!(vwap.update(&bar), None);
        bar.volume = 0.0;
        assert_eq!(vwap.update(&bar), Some(1.0));
        assert_eq!(vwap.update(&bar), None);
    }
}
