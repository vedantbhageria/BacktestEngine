//! Indicators calculated from other indicators: nested built-ins, basic maths
//! and custom Rust code.
//!
//! These run after the built-in price indicators, in request order, so every
//! input has already been written for the current observation. While an input
//! is unavailable the indicator is too, and its state does not advance.

use crate::history::{Bar, BarHistory, HistoryColumns as Columns, RingBuffer};
use crate::indicator_plan::{IndicatorId, IndicatorSpec, IndicatorValue};
use crate::indicators::{BollingerBands, Ema, Rsi, Sma, rate_of_change, weighted_sum};
use crate::rolling::{ExtremeKind, RollingBollingerBands, RollingExtreme, WeightedMovingAverage};
use std::num::NonZeroUsize;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceField { Open, High, Low, Close, Volume }

impl PriceField {
    pub(crate) fn column(self) -> Columns {
        match self {
            Self::Open => Columns::OPEN,
            Self::High => Columns::HIGH,
            Self::Low => Columns::LOW,
            Self::Close => Columns::CLOSE,
            Self::Volume => Columns::VOLUME,
        }
    }

    #[inline]
    fn read(self, bar: &Bar) -> f64 {
        match self {
            Self::Open => bar.open,
            Self::High => bar.high,
            Self::Low => bar.low,
            Self::Close => bar.close,
            Self::Volume => bar.volume,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BandLine { Upper, Middle, Lower }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MathOp { Add, Subtract, Multiply, Divide }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp { Greater, GreaterOrEqual, Less, LessOrEqual }

/// One side of a calculation or comparison.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Operand { Indicator(IndicatorId), Constant(f64) }

/// The definition of a custom indicator. One definition serves every
/// instrument; `start` creates the separate state each of them needs.
pub trait CustomIndicator: Send + Sync {
    /// Price fields that `update` reads. Others may hold no real data.
    fn columns(&self) -> Columns { Columns::NONE }

    /// Observations needed in the price slices, including the current one.
    /// `update` is not called until that many exist.
    fn history(&self) -> usize { 1 }

    fn start(&self) -> Box<dyn CustomState>;
}

/// The running state of a custom indicator for one instrument.
pub trait CustomState: Send {
    /// Called once per observation, when every input has a value. `None`, NaN
    /// and infinity all make the indicator unavailable for this observation.
    fn update(&mut self, input: &CustomInput<'_>) -> Option<f64>;
}

/// What a custom indicator may read for the current observation.
pub struct CustomInput<'a> {
    /// The current observation. Only the declared columns are meaningful.
    pub bar: &'a Bar,
    /// Current values of the input indicators, in the order they were listed.
    pub inputs: &'a [f64],
    history: &'a BarHistory,
    length: usize,
}

impl<'a> CustomInput<'a> {
    /// The last `history()` values of a declared column, oldest first.
    pub fn prices(&self, field: PriceField) -> &'a [f64] {
        assert!(self.history.columns().contains(field.column()), "The custom indicator did not declare {field:?}");
        let values = match field {
            PriceField::Open => self.history.open(),
            PriceField::High => self.history.high(),
            PriceField::Low => self.history.low(),
            PriceField::Close => self.history.close(),
            PriceField::Volume => self.history.volume(),
        };
        &values[values.len() - self.length..]
    }
}

/// A shared custom definition. Two requests are the same indicator only if
/// they share this definition and read the same inputs.
#[derive(Clone)]
pub struct CustomDefinition(Arc<dyn CustomIndicator>);

impl CustomDefinition {
    pub fn new(indicator: impl CustomIndicator + 'static) -> Self { Self(Arc::new(indicator)) }
    pub(crate) fn columns(&self) -> Columns { self.0.columns() }
    pub(crate) fn history(&self) -> usize { self.0.history() }
}

impl std::fmt::Debug for CustomDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("CustomDefinition") }
}

impl PartialEq for CustomDefinition {
    fn eq(&self, other: &Self) -> bool { std::ptr::addr_eq(Arc::as_ptr(&self.0), Arc::as_ptr(&other.0)) }
}

/// A built-in indicator reading another indicator instead of a price.
enum Series {
    Sma(Sma),
    Ema(Ema),
    Rsi(Rsi),
    Wma(WeightedMovingAverage),
    Extreme(RollingExtreme),
    Roc(RingBuffer<f64>, NonZeroUsize),
    Weighted(RingBuffer<f64>, Arc<[f64]>),
    Bands(RollingBollingerBands),
}

impl Series {
    /// `None` for indicators that need whole candles or have their own inputs.
    fn new(spec: &IndicatorSpec) -> Option<Self> {
        Some(match spec {
            IndicatorSpec::Sma(n) => Self::Sma(Sma::new(*n)),
            IndicatorSpec::Ema(n) => Self::Ema(Ema::new(*n)),
            IndicatorSpec::Rsi(n) => Self::Rsi(Rsi::new(*n)),
            IndicatorSpec::WeightedMovingAverage(n) => Self::Wma(WeightedMovingAverage::new(*n)),
            IndicatorSpec::HighestHigh(n) => Self::Extreme(RollingExtreme::new(*n, ExtremeKind::Highest)),
            IndicatorSpec::LowestLow(n) => Self::Extreme(RollingExtreme::new(*n, ExtremeKind::Lowest)),
            IndicatorSpec::RateOfChange(n) => Self::Roc(RingBuffer::new(n.checked_add(1)?), *n),
            IndicatorSpec::WeightedSum(weights) => Self::Weighted(RingBuffer::new(NonZeroUsize::new(weights.len())?), weights.clone()),
            IndicatorSpec::BollingerBands { period, deviations } => Self::Bands(RollingBollingerBands::new(*period, *deviations)?),
            _ => return None,
        })
    }

    #[inline]
    fn update(&mut self, value: f64) -> IndicatorValue {
        finite(match self {
            Self::Sma(state) => state.update(value),
            Self::Ema(state) => Some(state.update(value)),
            Self::Rsi(state) => state.update(value),
            Self::Wma(state) => state.update(value),
            Self::Extreme(state) => state.update(value),
            Self::Roc(values, period) => { values.push(value); rate_of_change(values.as_slice(), *period) }
            Self::Weighted(values, weights) => { values.push(value); weighted_sum(values.as_slice(), weights) }
            Self::Bands(state) => return state.update(value).map_or(IndicatorValue::Unavailable, IndicatorValue::Bands),
        })
    }
}

/// NaN or infinity would stay in a rolling sum forever, so neither is passed on.
#[inline]
fn finite(value: Option<f64>) -> IndicatorValue {
    value.filter(|value| value.is_finite()).map_or(IndicatorValue::Unavailable, IndicatorValue::Scalar)
}

#[inline]
fn read(operand: Operand, current: &[IndicatorValue]) -> Option<f64> {
    match operand { Operand::Indicator(id) => current[id].as_scalar(), Operand::Constant(value) => Some(value) }
}

enum Step {
    Price(PriceField),
    Band(IndicatorId, BandLine),
    Nested(IndicatorId, Series),
    Math(MathOp, Operand, Operand),
    Compare(CompareOp, Operand, Operand),
    Custom(Box<CustomStep>),
}

struct CustomStep {
    state: Box<dyn CustomState>,
    ids: Box<[IndicatorId]>,
    inputs: Box<[f64]>,
    length: usize,
}

impl CustomStep {
    fn update(&mut self, bar: &Bar, history: &BarHistory, current: &[IndicatorValue]) -> Option<f64> {
        if history.len() < self.length { return None; }
        for (input, &id) in self.inputs.iter_mut().zip(&self.ids) { *input = current[id].as_scalar()?; }
        self.state.update(&CustomInput { bar, inputs: &self.inputs, history, length: self.length })
    }
}

/// Every indicator of one instrument that the price kernels do not calculate.
#[derive(Default)]
pub(crate) struct DerivedKernels(Vec<(IndicatorId, Step)>);

impl DerivedKernels {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// The plan has validated `spec`. Call in request order.
    pub fn push(&mut self, id: IndicatorId, spec: &IndicatorSpec) {
        self.0.push((id, match spec {
            IndicatorSpec::Price(field) => Step::Price(*field),
            IndicatorSpec::Band { input, line } => Step::Band(*input, *line),
            IndicatorSpec::Nested { input, indicator } => Step::Nested(*input, Series::new(indicator).expect("Validated nested indicator")),
            IndicatorSpec::Math { op, left, right } => Step::Math(*op, *left, *right),
            IndicatorSpec::Compare { op, left, right } => Step::Compare(*op, *left, *right),
            IndicatorSpec::Custom { inputs, definition } => Step::Custom(Box::new(CustomStep {
                state: definition.0.start(), ids: inputs.clone().into(),
                inputs: vec![0.0; inputs.len()].into(), length: definition.history(),
            })),
            _ => unreachable!("Price kernels calculate {spec:?}"),
        }));
    }

    #[inline]
    pub fn update(&mut self, bar: &Bar, history: &BarHistory, current: &mut [IndicatorValue]) {
        for (id, step) in &mut self.0 {
            current[*id] = match step {
                Step::Price(field) => finite(Some(field.read(bar))),
                Step::Band(input, line) => match current[*input] {
                    IndicatorValue::Bands(BollingerBands { upper, middle, lower }) => finite(Some(match line {
                        BandLine::Upper => upper, BandLine::Middle => middle, BandLine::Lower => lower,
                    })),
                    _ => IndicatorValue::Unavailable,
                },
                Step::Nested(input, series) => current[*input].as_scalar().map_or(IndicatorValue::Unavailable, |value| series.update(value)),
                Step::Math(op, left, right) => finite(read(*left, current).zip(read(*right, current)).map(|(left, right)| match op {
                    MathOp::Add => left + right,
                    MathOp::Subtract => left - right,
                    MathOp::Multiply => left * right,
                    MathOp::Divide => left / right,
                })),
                Step::Compare(op, left, right) => match read(*left, current).zip(read(*right, current)) {
                    Some((left, right)) => IndicatorValue::Signal(match op {
                        CompareOp::Greater => left > right,
                        CompareOp::GreaterOrEqual => left >= right,
                        CompareOp::Less => left < right,
                        CompareOp::LessOrEqual => left <= right,
                    }),
                    None => IndicatorValue::Unavailable,
                },
                Step::Custom(custom) => finite(custom.update(bar, history, current)),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::indicator_plan::{IndicatorPlan, IndicatorPlanBuilder, IndicatorRequest, IndicatorUsage, InstrumentIndicators, PlanError};
    use crate::indicators::{bollinger_bands, highest, lowest, simple_moving_average, weighted_moving_average};
    use IndicatorValue::{Scalar, Signal, Unavailable};
    use Operand::{Constant, Indicator};

    fn n(value: usize) -> NonZeroUsize { NonZeroUsize::new(value).unwrap() }

    /// Uneven prices, long enough to pass the rolling rebase interval.
    fn bars() -> Vec<Bar> {
        (0..3000).map(|i| {
            let x = i as f64;
            let close = 100.0 + (x * 0.7).sin() * 9.0 + (x * 0.031).cos() * 20.0;
            Bar { timestamp_ns: i, open: close - 0.5, high: close + 1.0 + (x * 0.3).sin().abs(), low: close - 2.0,
                  close, volume: (i % 5) as f64 }
        }).collect()
    }

    /// Buffers are reused between instruments and timestamps, so every output
    /// must be written on every update. Leftover values would show up here.
    fn update(state: &mut InstrumentIndicators, bar: Bar, count: usize) -> Vec<IndicatorValue> {
        let mut output = vec![Scalar(-12345.0); count];
        state.update_into(bar, &mut output);
        output
    }

    fn assert_close(actual: IndicatorValue, expected: Option<f64>) {
        match (actual, expected) {
            (Scalar(actual), Some(expected)) => assert!((actual - expected).abs() < 1e-8, "{actual} != {expected}"),
            (Unavailable, None) => {}
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn macd_matches_separate_calculations() {
        let mut plan = IndicatorPlanBuilder::default();
        let fast = plan.add(IndicatorSpec::Ema(n(12)));
        let slow = plan.add(IndicatorSpec::Ema(n(26)));
        let line = plan.add(IndicatorSpec::Math { op: MathOp::Subtract, left: Indicator(fast), right: Indicator(slow) });
        let signal = plan.add(IndicatorSpec::Ema(n(9)).on(line));
        let histogram = plan.add(IndicatorSpec::Math { op: MathOp::Subtract, left: Indicator(line), right: Indicator(signal) });
        let crossed = plan.add(IndicatorSpec::CrossAbove { left: line, right: signal });
        let positive = plan.add(IndicatorSpec::Compare { op: CompareOp::Greater, left: Indicator(histogram), right: Constant(0.0) });
        let plan = plan.build().unwrap();
        let mut state = plan.instantiate();
        let (mut e12, mut e26, mut e9) = (Ema::new(n(12)), Ema::new(n(26)), Ema::new(n(9)));
        let (mut previous, mut crossings) = (None, 0);
        for bar in bars() {
            let values = update(&mut state, bar, 7);
            let expected_line = e12.update(bar.close) - e26.update(bar.close);
            let expected_signal = e9.update(expected_line);
            assert_eq!(values[line], Scalar(expected_line));
            assert_eq!(values[signal], Scalar(expected_signal));
            assert_eq!(values[histogram], Scalar(expected_line - expected_signal));
            assert_eq!(values[positive], Signal(expected_line - expected_signal > 0.0));
            let expected = previous.map(|(line, signal)| line <= signal && expected_line > expected_signal);
            assert_eq!(values[crossed], expected.map_or(Unavailable, Signal));
            crossings += usize::from(expected == Some(true));
            previous = Some((expected_line, expected_signal));
        }
        assert!(crossings > 10);
    }

    #[test]
    fn every_nested_indicator_matches_its_window_function() {
        let weights: Arc<[f64]> = Arc::from([0.2, 0.5, 0.3]);
        let nested = [
            IndicatorSpec::Sma(n(5)), IndicatorSpec::WeightedMovingAverage(n(5)), IndicatorSpec::HighestHigh(n(5)),
            IndicatorSpec::LowestLow(n(5)), IndicatorSpec::RateOfChange(n(5)), IndicatorSpec::WeightedSum(weights.clone()),
            IndicatorSpec::Ema(n(5)), IndicatorSpec::Rsi(n(5)), IndicatorSpec::BollingerBands { period: n(5), deviations: 2.0 },
        ];
        let mut plan = IndicatorPlanBuilder::default();
        let rsi = plan.add(IndicatorSpec::Rsi(n(14)));
        for spec in nested { plan.add(spec.on(rsi)); }
        let upper = plan.add(IndicatorSpec::Band { input: 9, line: BandLine::Upper });
        let mut state = plan.build().unwrap().instantiate();
        let (mut source, mut ema, mut second_rsi) = (Rsi::new(n(14)), Ema::new(n(5)), Rsi::new(n(5)));
        let mut seen = Vec::new();
        for (row, bar) in bars().into_iter().enumerate() {
            let values = update(&mut state, bar, 11);
            let value = source.update(bar.close);
            assert_close(values[rsi], value);
            let Some(value) = value else {
                assert!(row < 14 && values.iter().all(|value| *value == Unavailable));
                continue;
            };
            seen.push(value);
            assert_close(values[1], simple_moving_average(&seen, n(5)));
            assert_close(values[2], weighted_moving_average(&seen, n(5)));
            assert_close(values[3], highest(&seen, n(5)));
            assert_close(values[4], lowest(&seen, n(5)));
            assert_close(values[5], rate_of_change(&seen, n(5)));
            assert_close(values[6], weighted_sum(&seen, &weights));
            assert_close(values[7], Some(ema.update(value)));
            assert_close(values[8], second_rsi.update(value));
            assert_close(values[upper], bollinger_bands(&seen, n(5), 2.0).map(|bands| bands.upper));
        }
    }

    /// Close position within the range of recent bars, scaled by an input.
    struct RangePosition;
    struct RangePositionState { calls: usize }

    impl CustomIndicator for RangePosition {
        fn columns(&self) -> Columns { Columns::HIGH | Columns::LOW | Columns::CLOSE }
        fn history(&self) -> usize { 4 }
        fn start(&self) -> Box<dyn CustomState> { Box::new(RangePositionState { calls: 0 }) }
    }

    impl CustomState for RangePositionState {
        fn update(&mut self, input: &CustomInput<'_>) -> Option<f64> {
            self.calls += 1;
            let (highs, lows) = (input.prices(PriceField::High), input.prices(PriceField::Low));
            assert_eq!((highs.len(), lows.len()), (4, 4));
            assert_eq!(input.prices(PriceField::Close)[3], input.bar.close);
            let (top, bottom) = (highest(highs, n(4))?, lowest(lows, n(4))?);
            Some((input.bar.close - bottom) / (top - bottom) * input.inputs[0] + self.calls as f64)
        }
    }

    #[test]
    fn custom_indicators_read_prices_and_inputs_and_can_be_nested() {
        let mut plan = IndicatorPlanBuilder::default();
        let rsi = plan.add(IndicatorSpec::Rsi(n(6)));
        let custom = plan.add(IndicatorSpec::Custom { inputs: vec![rsi], definition: CustomDefinition::new(RangePosition) });
        let average = plan.add(IndicatorSpec::Sma(n(3)).on(custom));
        // A longer history elsewhere must not lengthen the custom one.
        plan.add(IndicatorSpec::WeightedSum(Arc::from([0.1; 40])));
        let plan = plan.build().unwrap();
        assert_eq!(plan.input_columns(), Columns::HIGH | Columns::LOW | Columns::CLOSE);
        // Two instruments: their states must not mix.
        let mut states = [plan.instantiate(), plan.instantiate()];
        for (state, scale) in states.iter_mut().zip([1.0, 3.0]) {
            let bars: Vec<_> = bars().into_iter().map(|bar| Bar { high: bar.high * scale, low: bar.low * scale, close: bar.close * scale, ..bar }).collect();
            let (mut source, mut seen) = (Rsi::new(n(6)), Vec::new());
            for (row, bar) in bars.iter().enumerate() {
                let values = update(state, *bar, 4);
                let expected = source.update(bar.close).map(|rsi| {
                    let window = &bars[row - 3..=row];
                    let top = window.iter().map(|bar| bar.high).fold(f64::MIN, f64::max);
                    let bottom = window.iter().map(|bar| bar.low).fold(f64::MAX, f64::min);
                    (bar.close - bottom) / (top - bottom) * rsi + (seen.len() + 1) as f64
                });
                seen.extend(expected);
                assert_close(values[custom], expected);
                assert_close(values[average], simple_moving_average(&seen, n(3)));
            }
        }
    }

    #[test]
    fn undefined_values_pause_what_reads_them() {
        let mut plan = IndicatorPlanBuilder::default();
        let volume = plan.add(IndicatorSpec::Price(PriceField::Volume));
        let close = plan.add(IndicatorSpec::Price(PriceField::Close));
        let ratio = plan.add(IndicatorSpec::Math { op: MathOp::Divide, left: Indicator(close), right: Indicator(volume) });
        let average = plan.add(IndicatorSpec::Sma(n(3)).on(ratio));
        let large = plan.add(IndicatorSpec::Compare { op: CompareOp::GreaterOrEqual, left: Indicator(ratio), right: Constant(50.0) });
        let plan = plan.build().unwrap();
        assert_eq!(plan.input_columns(), Columns::CLOSE | Columns::VOLUME);
        let mut state = plan.instantiate();
        let mut seen = Vec::new();
        for bar in bars() {
            let values = update(&mut state, bar, 5);
            assert_eq!(values[volume], Scalar(bar.volume));
            if bar.volume == 0.0 {
                assert_eq!(values[ratio..], [Unavailable; 3]);
                continue;
            }
            seen.push(bar.close / bar.volume);
            assert_close(values[ratio], seen.last().copied());
            assert_close(values[average], simple_moving_average(&seen, n(3)));
            assert_eq!(values[large], Signal(bar.close / bar.volume >= 50.0));
        }
    }

    /// Counts how many states the plan creates.
    struct Counted(Arc<std::sync::atomic::AtomicUsize>);
    struct CountedState;
    impl CustomIndicator for Counted {
        fn start(&self) -> Box<dyn CustomState> { self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed); Box::new(CountedState) }
    }
    impl CustomState for CountedState {
        fn update(&mut self, input: &CustomInput<'_>) -> Option<f64> { Some(input.inputs[0] * 2.0) }
    }

    #[test]
    fn identical_requests_are_calculated_once() {
        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let definition = CustomDefinition::new(Counted(started.clone()));
        let custom = |input| IndicatorSpec::Custom { inputs: vec![input], definition: definition.clone() };
        let mut plan = IndicatorPlanBuilder::default();
        // Two copies of a whole chain, differing only in the IDs they name.
        for base in [0, 5] {
            assert_eq!(plan.add(IndicatorSpec::Sma(n(20))), base);
            plan.add(IndicatorSpec::Rsi(n(14)).on(base));
            plan.add(custom(base + 1));
            plan.add(IndicatorSpec::CrossAbove { left: base, right: base + 2 });
            plan.add(IndicatorSpec::BollingerBands { period: n(20), deviations: 2.0 });
        }
        let different = plan.add(IndicatorSpec::Sma(n(21)));
        let plan = plan.build().unwrap();
        assert_eq!(plan.reused_indicator_count(), 5);
        // The shared window still serves the average and the bands.
        assert_eq!((plan.fused_window_count(), plan.fused_indicator_count()), (1, 2));
        let mut state = plan.instantiate();
        assert_eq!(started.load(std::sync::atomic::Ordering::Relaxed), 1);
        for bar in bars() {
            let values = update(&mut state, bar, 11);
            assert_eq!(values[..5], values[5..10]);
        }
        assert!(state.update(bars()[0])[different].as_scalar().is_some());
    }

    #[test]
    fn a_required_copy_marks_the_calculation_it_uses() {
        let request = |spec, usage| IndicatorRequest { spec, usage };
        let plan = IndicatorPlan::new(vec![
            request(IndicatorSpec::Rsi(n(14)), IndicatorUsage::Optional),
            request(IndicatorSpec::Ema(n(3)).on(0), IndicatorUsage::Optional),
            request(IndicatorSpec::Ema(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::Ema(n(3)).on(0), IndicatorUsage::Strategy),
        ]).unwrap();
        let usage: Vec<_> = plan.requests().iter().map(|request| request.usage).collect();
        assert_eq!(usage, [IndicatorUsage::Strategy, IndicatorUsage::Strategy, IndicatorUsage::Optional, IndicatorUsage::Strategy]);
    }

    #[test]
    fn invalid_hierarchies_are_rejected() {
        struct NoHistory;
        impl CustomIndicator for NoHistory {
            fn history(&self) -> usize { 0 }
            fn start(&self) -> Box<dyn CustomState> { unreachable!() }
        }
        let bands = || IndicatorSpec::BollingerBands { period: n(5), deviations: 2.0 };
        let compare = |left, right| IndicatorSpec::Compare { op: CompareOp::Less, left, right };
        let second = |first: IndicatorSpec, second: IndicatorSpec| {
            let mut plan = IndicatorPlanBuilder::default();
            plan.add(first);
            plan.add(second);
            plan.build().map(|_| ()).unwrap_err()
        };
        let sma = || IndicatorSpec::Sma(n(5));
        for input in [1, 2, usize::MAX] {
            assert_eq!(second(sma(), IndicatorSpec::Ema(n(3)).on(input)), PlanError::InvalidDependency(1));
            assert_eq!(second(sma(), compare(Constant(1.0), Indicator(input))), PlanError::InvalidDependency(1));
            assert_eq!(second(sma(), IndicatorSpec::Custom { inputs: vec![0, input], definition: CustomDefinition::new(NoHistoryButValid) }),
                       PlanError::InvalidDependency(1));
        }
        // Bands and signals are not single numbers; only bands have lines.
        assert_eq!(second(bands(), sma().on(0)), PlanError::InvalidDependency(1));
        assert_eq!(second(sma(), IndicatorSpec::Band { input: 0, line: BandLine::Lower }), PlanError::InvalidDependency(1));
        let mut plan = IndicatorPlanBuilder::default();
        plan.add(sma());
        plan.add(compare(Indicator(0), Constant(1.0)));
        plan.add(sma().on(1));
        assert_eq!(plan.build().unwrap_err(), PlanError::InvalidDependency(2));
        for nested in [IndicatorSpec::Atr(n(5)), IndicatorSpec::BarVwap(n(5)), sma().on(0), IndicatorSpec::Price(PriceField::Open)] {
            assert_eq!(second(sma(), nested.on(0)), PlanError::InvalidNesting(1));
        }
        assert_eq!(second(sma(), compare(Indicator(0), Constant(f64::NAN))), PlanError::InvalidConstant(1));
        assert_eq!(second(sma(), IndicatorSpec::WeightedSum(Arc::from([])).on(0)), PlanError::InvalidWeights(1));
        assert_eq!(second(sma(), IndicatorSpec::BollingerBands { period: n(5), deviations: -1.0 }.on(0)), PlanError::InvalidDeviation(1));
        assert_eq!(second(sma(), IndicatorSpec::Rsi(n(usize::MAX)).on(0)), PlanError::InvalidLookback(1));
        assert_eq!(second(sma(), IndicatorSpec::Custom { inputs: vec![], definition: CustomDefinition::new(NoHistory) }), PlanError::InvalidLookback(1));
    }

    struct NoHistoryButValid;
    impl CustomIndicator for NoHistoryButValid {
        fn start(&self) -> Box<dyn CustomState> { unreachable!() }
    }
}
