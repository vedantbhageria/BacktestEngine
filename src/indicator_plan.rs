//! Indicator selection and eager per-instrument execution. The plan records
//! strategy dependencies independently of the current evaluation policy.

use crate::history::{Bar, BarHistory, HistoryColumns as Columns};
use crate::indicators::{Atr, BollingerBands, Rsi, Sma, rate_of_change, weighted_sum};
use crate::rolling::{ExtremeKind, RollingBarVwap, RollingBollingerBands, RollingExtreme, SharedRollingWindow,
                     WeightedMovingAverage, WindowRequirements};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub type IndicatorId = usize;

#[derive(Debug, Clone)]
pub enum IndicatorSpec {
    Sma(NonZeroUsize),
    Ema(NonZeroUsize),
    Rsi(NonZeroUsize),
    Atr(NonZeroUsize),
    WeightedMovingAverage(NonZeroUsize),
    HighestHigh(NonZeroUsize),
    LowestLow(NonZeroUsize),
    RateOfChange(NonZeroUsize),
    BollingerBands { period: NonZeroUsize, deviations: f64 },
    BarVwap(NonZeroUsize),
    WeightedSum(Arc<[f64]>),
    CrossAbove { left: IndicatorId, right: IndicatorId },
}

impl IndicatorSpec {
    pub fn input_columns(&self) -> Columns {
        match self {
            Self::Atr(_) => Columns::HIGH | Columns::LOW | Columns::CLOSE,
            Self::BarVwap(_) => Columns::HIGH | Columns::LOW | Columns::CLOSE | Columns::VOLUME,
            Self::HighestHigh(_) => Columns::HIGH,
            Self::LowestLow(_) => Columns::LOW,
            Self::CrossAbove { .. } => Columns::NONE,
            _ => Columns::CLOSE,
        }
    }

    fn history_capacity(&self) -> Option<usize> {
        match self {
            Self::Rsi(period) | Self::RateOfChange(period) => period.get().checked_add(1),
            Self::Sma(period) | Self::Ema(period) | Self::Atr(period) | Self::WeightedMovingAverage(period) |
            Self::HighestHigh(period) | Self::LowestLow(period) | Self::BarVwap(period) |
            Self::BollingerBands { period, .. } => Some(period.get()),
            Self::WeightedSum(weights) => Some(weights.len()),
            Self::CrossAbove { .. } => Some(1),
        }
    }

    fn is_scalar(&self) -> bool {
        !matches!(self, Self::BollingerBands { .. } | Self::CrossAbove { .. })
    }

    // The compact layout follows the same independent-kernel grouping order.
    fn group_rank(&self) -> usize {
        match self {
            Self::Sma(_) => 0, Self::Ema(_) => 1, Self::Rsi(_) => 2, Self::Atr(_) => 3,
            Self::WeightedMovingAverage(_) => 4, Self::HighestHigh(_) => 5, Self::LowestLow(_) => 6,
            Self::RateOfChange(_) => 7, Self::BollingerBands { .. } => 8,
            Self::BarVwap(_) => 9, Self::WeightedSum(_) => 10, Self::CrossAbove { .. } => 11,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndicatorUsage { Strategy, Optional }

#[derive(Debug, Clone)]
pub struct IndicatorRequest {
    pub spec: IndicatorSpec,
    pub usage: IndicatorUsage,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IndicatorValue {
    Unavailable,
    Scalar(f64),
    Bands(BollingerBands),
    Signal(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputSlot { Scalar(usize), Bands(usize), Signal(usize) }

impl OutputSlot {
    fn index(self) -> usize {
        match self { Self::Scalar(index) | Self::Bands(index) | Self::Signal(index) => index }
    }
}

/// Compact typed output buffers indexed by the same stable indicator IDs as the plan.
pub struct IndicatorFrame {
    layout: Arc<[OutputSlot]>,
    scalars: Vec<f64>,
    valid: Vec<u8>,
    non_scalar: Option<Box<NonScalarFrame>>,
}

struct NonScalarFrame {
    bands: Vec<Option<BollingerBands>>,
    signals: Vec<Option<bool>>,
}

impl IndicatorFrame {
    fn new(layout: Arc<[OutputSlot]>) -> Self {
        let (mut scalar_count, mut band_count, mut signal_count) = (0, 0, 0);
        for slot in layout.iter() {
            match slot { OutputSlot::Scalar(_) => scalar_count += 1, OutputSlot::Bands(_) => band_count += 1, OutputSlot::Signal(_) => signal_count += 1 }
        }
        let non_scalar = (band_count > 0 || signal_count > 0).then(|| Box::new(NonScalarFrame {
            bands: vec![None; band_count], signals: vec![None; signal_count],
        }));
        Self { layout, scalars: vec![0.0; scalar_count], valid: vec![0; scalar_count], non_scalar }
    }

    pub fn len(&self) -> usize { self.layout.len() }
    pub fn is_empty(&self) -> bool { self.layout.is_empty() }
    pub fn layout(&self) -> &[OutputSlot] { &self.layout }
    /// Physically contiguous results in kernel-group order; consult the validity
    /// buffer for warm-up and the plan layout for logical indicator IDs.
    pub fn scalar_values(&self) -> &[f64] { &self.scalars }
    pub fn scalar_validity(&self) -> &[u8] { &self.valid }
    pub fn band_values(&self) -> &[Option<BollingerBands>] { self.non_scalar.as_ref().map_or(&[], |frame| frame.bands.as_slice()) }
    pub fn signal_values(&self) -> &[Option<bool>] { self.non_scalar.as_ref().map_or(&[], |frame| frame.signals.as_slice()) }
    pub fn get(&self, id: IndicatorId) -> Option<IndicatorValue> {
        Some(match *self.layout.get(id)? {
            OutputSlot::Scalar(slot) => IndicatorValue::scalar(self.read_scalar(slot)),
            OutputSlot::Bands(slot) => self.band_values()[slot].map_or(IndicatorValue::Unavailable, IndicatorValue::Bands),
            OutputSlot::Signal(slot) => self.signal_values()[slot].map_or(IndicatorValue::Unavailable, IndicatorValue::Signal),
        })
    }
}

impl IndicatorValue {
    #[inline]
    fn scalar(value: Option<f64>) -> Self {
        value.map_or(Self::Unavailable, Self::Scalar)
    }

    pub fn as_scalar(self) -> Option<f64> {
        match self { Self::Scalar(value) => Some(value), _ => None }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    InvalidLookback(IndicatorId),
    InvalidDeviation(IndicatorId),
    InvalidWeights(IndicatorId),
    InvalidDependency(IndicatorId),
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidLookback(id) => write!(f, "Indicator {id} has an invalid history length"),
            Self::InvalidDeviation(id) => write!(f, "Indicator {id} has an invalid Bollinger deviation"),
            Self::InvalidWeights(id) => write!(f, "Indicator {id} has empty or non-finite weights"),
            Self::InvalidDependency(id) => write!(f, "Indicator {id} must depend on earlier scalar indicators"),
        }
    }
}

impl std::error::Error for PlanError {}

/// Stable indicator IDs are their positions in the request list. All requested
/// indicators, including optional ones, are currently evaluated eagerly.
#[derive(Debug, Clone)]
pub struct IndicatorPlan {
    requests: Vec<IndicatorRequest>,
    columns: Columns,
    history_capacity: NonZeroUsize,
    output_layout: Arc<[OutputSlot]>,
    fused_windows: Vec<FusedWindowPlan>,
    fused_requests: Vec<bool>,
}

impl IndicatorPlan {
    pub fn new(mut requests: Vec<IndicatorRequest>) -> Result<Self, PlanError> {
        let mut columns = Columns::NONE;
        let mut history_capacity = 1;
        for (id, request) in requests.iter().enumerate() {
            let length = request.spec.history_capacity().ok_or(PlanError::InvalidLookback(id))?;
            match &request.spec {
                IndicatorSpec::BollingerBands { deviations, .. } if !deviations.is_finite() || *deviations < 0.0 => {
                    return Err(PlanError::InvalidDeviation(id));
                }
                IndicatorSpec::WeightedSum(weights) if weights.is_empty() || weights.iter().any(|weight| !weight.is_finite()) => {
                    return Err(PlanError::InvalidWeights(id));
                }
                IndicatorSpec::CrossAbove { left, right } => {
                    if *left >= id || *right >= id || !requests[*left].spec.is_scalar() || !requests[*right].spec.is_scalar() {
                        return Err(PlanError::InvalidDependency(id));
                    }
                }
                _ => {}
            }
            if length.checked_mul(2).is_none() { return Err(PlanError::InvalidLookback(id)); }
            history_capacity = history_capacity.max(length);
            columns = columns | request.spec.input_columns();
        }

        // A strategy-required crossover also requires its inputs. The current
        // eager policy computes both roles, but this dependency is explicit for
        // future lazy/display-driven evaluation.
        for id in (0..requests.len()).rev() {
            if requests[id].usage == IndicatorUsage::Strategy {
                if let IndicatorSpec::CrossAbove { left, right } = requests[id].spec {
                    requests[left].usage = IndicatorUsage::Strategy;
                    requests[right].usage = IndicatorUsage::Strategy;
                }
            }
        }
        let mut output_layout = vec![OutputSlot::Scalar(0); requests.len()];
        let (mut scalar, mut bands, mut signals) = (0, 0, 0);
        for rank in 0..12 {
            for (id, request) in requests.iter().enumerate().filter(|(_, request)| request.spec.group_rank() == rank) {
                output_layout[id] = match request.spec {
                    IndicatorSpec::BollingerBands { .. } => { let i = bands; bands += 1; OutputSlot::Bands(i) }
                    IndicatorSpec::CrossAbove { .. } => { let i = signals; signals += 1; OutputSlot::Signal(i) }
                    _ => { let i = scalar; scalar += 1; OutputSlot::Scalar(i) }
                };
            }
        }
        let (fused_windows, fused_requests) = compile_windows(&requests, &output_layout);
        for window in &fused_windows {
            let length = window.period.get().checked_add(1).ok_or(PlanError::InvalidLookback(window.outputs[0].0))?;
            if length.checked_mul(2).is_none() { return Err(PlanError::InvalidLookback(window.outputs[0].0)); }
            history_capacity = history_capacity.max(length);
        }
        Ok(Self { requests, columns, history_capacity: NonZeroUsize::new(history_capacity).unwrap(),
                  output_layout: output_layout.into(), fused_windows, fused_requests })
    }

    pub fn requests(&self) -> &[IndicatorRequest] { &self.requests }
    pub fn input_columns(&self) -> Columns { self.columns }
    pub fn history_capacity(&self) -> NonZeroUsize { self.history_capacity }
    pub fn output_layout(&self) -> &[OutputSlot] { &self.output_layout }
    pub fn fused_window_count(&self) -> usize { self.fused_windows.len() }
    pub fn fused_indicator_count(&self) -> usize { self.fused_requests.iter().filter(|&&fused| fused).count() }

    /// Create independent indicator state for one instrument. All instruments
    /// sharing this plan can reuse the same configurations and input projection.
    pub fn instantiate(&self) -> InstrumentIndicators {
        let count = self.requests.len();
        let (price_kernels, kernels, crossings) = KernelGroups::from_requests(&self.requests, &self.fused_requests, None);
        let crossing = (!crossings.is_empty()).then(|| Box::new(CrossingState { dependencies: crossings, previous: vec![IndicatorValue::Unavailable; count] }));
        IndicatorState {
            history: BarHistory::with_columns(self.history_capacity, self.columns),
            price_kernels,
            kernels,
            fused_windows: self.fused_windows.iter().map(|window| FusedWindowKernel::new(window, None)).collect(),
            crossing,
            current: vec![IndicatorValue::Unavailable; count],
        }
    }

    /// Same compiled indicator groups with compact typed output buffers.
    pub fn instantiate_compact(&self) -> CompactInstrumentIndicators {
        let (price_kernels, kernels, crossings) = KernelGroups::from_requests(&self.requests, &self.fused_requests, Some(&self.output_layout));
        let crossing = (!crossings.is_empty()).then(|| Box::new(CrossingState { dependencies: crossings, previous: IndicatorFrame::new(self.output_layout.clone()) }));
        IndicatorState {
            history: BarHistory::with_columns(self.history_capacity, self.columns),
            price_kernels,
            kernels,
            fused_windows: self.fused_windows.iter().map(|window| FusedWindowKernel::new(window, Some(&self.output_layout))).collect(),
            crossing,
            current: IndicatorFrame::new(self.output_layout.clone()),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum WindowOutput { Sma, Wma, Highest, Lowest, Roc, Bands(f64), Vwap }

#[derive(Debug, Clone)]
struct FusedWindowPlan {
    period: NonZeroUsize,
    requirements: WindowRequirements,
    outputs: Vec<(IndicatorId, WindowOutput)>,
    logical_outputs: Arc<FusedOutputLayout>,
    compact_outputs: Arc<FusedOutputLayout>,
}

fn normalized_linear_weights(weights: &[f64]) -> bool {
    let n = weights.len() as f64;
    let denominator = n * (n + 1.0) * 0.5;
    !weights.is_empty() && weights.iter().enumerate().all(|(i, &weight)| weight == (i + 1) as f64 / denominator)
}

fn window_candidate(spec: &IndicatorSpec) -> Option<(NonZeroUsize, WindowOutput)> {
    Some(match spec {
        IndicatorSpec::Sma(n) => (*n, WindowOutput::Sma),
        IndicatorSpec::WeightedMovingAverage(n) => (*n, WindowOutput::Wma),
        IndicatorSpec::HighestHigh(n) => (*n, WindowOutput::Highest),
        IndicatorSpec::LowestLow(n) => (*n, WindowOutput::Lowest),
        IndicatorSpec::RateOfChange(n) => (*n, WindowOutput::Roc),
        IndicatorSpec::BollingerBands { period, deviations } => (*period, WindowOutput::Bands(*deviations)),
        IndicatorSpec::BarVwap(n) => (*n, WindowOutput::Vwap),
        IndicatorSpec::WeightedSum(weights) if normalized_linear_weights(weights) => {
            (NonZeroUsize::new(weights.len())?, WindowOutput::Wma)
        }
        _ => return None,
    })
}

fn compile_windows(requests: &[IndicatorRequest], layout: &[OutputSlot]) -> (Vec<FusedWindowPlan>, Vec<bool>) {
    let mut by_period: BTreeMap<NonZeroUsize, Vec<(IndicatorId, WindowOutput)>> = BTreeMap::new();
    for (id, request) in requests.iter().enumerate() {
        if let Some((period, output)) = window_candidate(&request.spec) {
            by_period.entry(period).or_default().push((id, output));
        }
    }
    let mut windows = Vec::new();
    let mut fused = vec![false; requests.len()];
    for (period, outputs) in by_period {
        // Keep isolated indicator kernels simple. A shared period with multiple
        // selected outputs can reuse a single outgoing bar and rolling state.
        if outputs.len() < 2 { continue; }
        let mut requirements = WindowRequirements::default();
        for &(id, output) in &outputs {
            fused[id] = true;
            match output {
                WindowOutput::Sma => requirements.mean = true,
                WindowOutput::Wma => requirements.weighted = true,
                WindowOutput::Highest => requirements.highest = true,
                WindowOutput::Lowest => requirements.lowest = true,
                WindowOutput::Roc => requirements.rate_of_change = true,
                WindowOutput::Bands(_) => { requirements.mean = true; requirements.variance = true; }
                WindowOutput::Vwap => requirements.vwap = true,
            }
        }
        let logical_outputs = Arc::new(FusedOutputLayout::new(&outputs, None));
        let compact_outputs = Arc::new(FusedOutputLayout::new(&outputs, Some(layout)));
        windows.push(FusedWindowPlan { period, requirements, outputs, logical_outputs, compact_outputs });
    }
    (windows, fused)
}

#[derive(Debug, Default)]
struct FusedOutputLayout {
    sma: Vec<IndicatorId>,
    wma: Vec<IndicatorId>,
    highest: Vec<IndicatorId>,
    lowest: Vec<IndicatorId>,
    roc: Vec<IndicatorId>,
    bands: Vec<(IndicatorId, f64)>,
    vwap: Vec<IndicatorId>,
}

impl FusedOutputLayout {
    fn new(outputs: &[(IndicatorId, WindowOutput)], layout: Option<&[OutputSlot]>) -> Self {
        let mut result = Self::default();
        for &(id, output) in outputs {
            let id = layout.map_or(id, |slots| slots[id].index());
            match output {
                WindowOutput::Sma => result.sma.push(id),
                WindowOutput::Wma => result.wma.push(id),
                WindowOutput::Highest => result.highest.push(id),
                WindowOutput::Lowest => result.lowest.push(id),
                WindowOutput::Roc => result.roc.push(id),
                WindowOutput::Bands(deviations) => result.bands.push((id, deviations)),
                WindowOutput::Vwap => result.vwap.push(id),
            }
        }
        result
    }
}

struct FusedWindowKernel {
    state: SharedRollingWindow,
    outputs: Arc<FusedOutputLayout>,
}

impl FusedWindowKernel {
    fn new(plan: &FusedWindowPlan, layout: Option<&[OutputSlot]>) -> Self {
        let outputs = if layout.is_some() { &plan.compact_outputs } else { &plan.logical_outputs };
        Self { state: SharedRollingWindow::new(plan.period, plan.requirements), outputs: outputs.clone() }
    }

    #[inline]
    fn update<O: OutputWriter>(&mut self, bar: &Bar, history: &BarHistory, output: &mut O) {
        let values = self.state.update(bar, history);
        for &id in &self.outputs.sma { output.write_scalar(id, values.sma); }
        for &id in &self.outputs.wma { output.write_scalar(id, values.weighted_average); }
        for &id in &self.outputs.highest { output.write_scalar(id, values.highest); }
        for &id in &self.outputs.lowest { output.write_scalar(id, values.lowest); }
        for &id in &self.outputs.roc { output.write_scalar(id, values.rate_of_change); }
        for &(id, deviations) in &self.outputs.bands { output.write_bands(id, values.bands(deviations)); }
        for &id in &self.outputs.vwap { output.write_scalar(id, values.vwap); }
    }
}

type Indexed<T> = (IndicatorId, T);
type Crossing = (IndicatorId, IndicatorId, IndicatorId);

enum KernelGroup {
    Atr(Vec<Indexed<Atr>>),
    Highest(Vec<Indexed<RollingExtreme>>),
    Lowest(Vec<Indexed<RollingExtreme>>),
    Roc(Vec<Indexed<NonZeroUsize>>),
    Bands(Vec<Indexed<RollingBollingerBands>>),
    Vwap(Vec<Indexed<RollingBarVwap>>),
    Weighted(Vec<Indexed<Arc<[f64]>>>),
}

struct EmaState { alpha: f64, value: f64 }

/// These independent close-price kernels share the same market input. Keeping
/// them in one directly invoked stage avoids dynamic dispatch between families.
#[derive(Default)]
struct PriceKernels {
    sma: Vec<Indexed<Sma>>,
    ema: Vec<Indexed<EmaState>>,
    ema_initialized: bool,
    rsi: Vec<Indexed<Rsi>>,
    wma: Vec<Indexed<WeightedMovingAverage>>,
}

impl PriceKernels {
    #[inline]
    fn update<O: OutputWriter>(&mut self, close: f64, current: &mut O) {
        evaluate(&mut self.sma, current, |state| state.update(close));
        if self.ema_initialized {
            evaluate(&mut self.ema, current, |state| {
                state.value += (close - state.value) * state.alpha;
                Some(state.value)
            });
        } else {
            evaluate(&mut self.ema, current, |state| { state.value = close; Some(close) });
            self.ema_initialized = true;
        }
        evaluate(&mut self.rsi, current, |state| state.update(close));
        evaluate(&mut self.wma, current, |state| state.update(close));
    }
}

#[derive(Default)]
struct KernelGroups {
    price: PriceKernels,
    atr: Vec<Indexed<Atr>>,
    highest: Vec<Indexed<RollingExtreme>>,
    lowest: Vec<Indexed<RollingExtreme>>,
    roc: Vec<Indexed<NonZeroUsize>>,
    bands: Vec<Indexed<RollingBollingerBands>>,
    vwap: Vec<Indexed<RollingBarVwap>>,
    weighted: Vec<Indexed<Arc<[f64]>>>,
    crossings: Vec<Crossing>,
}

impl KernelGroups {
    fn from_requests(requests: &[IndicatorRequest], fused: &[bool], layout: Option<&[OutputSlot]>) -> (PriceKernels, Vec<KernelGroup>, Vec<Crossing>) {
        let mut groups = Self::default();
        for (id, request) in requests.iter().enumerate() {
            if fused[id] { continue; }
            let id = layout.map_or(id, |slots| slots[id].index());
            match &request.spec {
                IndicatorSpec::Sma(n) => groups.price.sma.push((id, Sma::new(*n))),
                IndicatorSpec::Ema(n) => groups.price.ema.push((id, EmaState { alpha: 2.0 / (n.get() as f64 + 1.0), value: 0.0 })),
                IndicatorSpec::Rsi(n) => groups.price.rsi.push((id, Rsi::new(*n))),
                IndicatorSpec::Atr(n) => groups.atr.push((id, Atr::new(*n))),
                IndicatorSpec::WeightedMovingAverage(n) => groups.price.wma.push((id, WeightedMovingAverage::new(*n))),
                IndicatorSpec::HighestHigh(n) => groups.highest.push((id, RollingExtreme::new(*n, ExtremeKind::Highest))),
                IndicatorSpec::LowestLow(n) => groups.lowest.push((id, RollingExtreme::new(*n, ExtremeKind::Lowest))),
                IndicatorSpec::RateOfChange(n) => groups.roc.push((id, *n)),
                IndicatorSpec::BollingerBands { period, deviations } => groups.bands.push((id, RollingBollingerBands::new(*period, *deviations).expect("Validated deviations"))),
                IndicatorSpec::BarVwap(n) => groups.vwap.push((id, RollingBarVwap::new(*n))),
                IndicatorSpec::WeightedSum(weights) if normalized_linear_weights(weights) => {
                    groups.price.wma.push((id, WeightedMovingAverage::new(NonZeroUsize::new(weights.len()).unwrap())));
                }
                IndicatorSpec::WeightedSum(weights) => groups.weighted.push((id, weights.clone())),
                IndicatorSpec::CrossAbove { left, right } => {
                    groups.crossings.push((id, layout.map_or(*left, |slots| slots[*left].index()),
                                           layout.map_or(*right, |slots| slots[*right].index())));
                }
            }
        }
        let mut active = Vec::new();
        // Only nonempty groups are dispatched during replay. Scalar indicators
        // are independent and crossovers are evaluated after their inputs.
        macro_rules! add_group {
            ($field:ident, $variant:ident) => {
                if !groups.$field.is_empty() { active.push(KernelGroup::$variant(groups.$field)); }
            };
        }
        add_group!(atr, Atr);
        add_group!(highest, Highest);
        add_group!(lowest, Lowest);
        add_group!(roc, Roc);
        add_group!(bands, Bands);
        add_group!(vwap, Vwap);
        add_group!(weighted, Weighted);
        (groups.price, active, groups.crossings)
    }
}

trait OutputWriter {
    fn write_scalar(&mut self, id: IndicatorId, value: Option<f64>);
    fn write_bands(&mut self, id: IndicatorId, value: Option<BollingerBands>);
    fn write_signal(&mut self, id: IndicatorId, value: Option<bool>);
    fn read_scalar(&self, id: IndicatorId) -> Option<f64>;
    #[inline]
    fn evaluate_scalar<T>(&mut self, states: &mut [Indexed<T>], mut update: impl FnMut(&mut T) -> Option<f64>) {
        for (id, state) in states { self.write_scalar(*id, update(state)); }
    }
}

impl OutputWriter for Vec<IndicatorValue> {
    #[inline]
    fn write_scalar(&mut self, id: IndicatorId, value: Option<f64>) { self[id] = IndicatorValue::scalar(value); }
    #[inline]
    fn write_bands(&mut self, id: IndicatorId, value: Option<BollingerBands>) { self[id] = value.map_or(IndicatorValue::Unavailable, IndicatorValue::Bands); }
    #[inline]
    fn write_signal(&mut self, id: IndicatorId, value: Option<bool>) { self[id] = value.map_or(IndicatorValue::Unavailable, IndicatorValue::Signal); }
    #[inline]
    fn read_scalar(&self, id: IndicatorId) -> Option<f64> { self[id].as_scalar() }
}

impl OutputWriter for IndicatorFrame {
    #[inline]
    fn write_scalar(&mut self, id: IndicatorId, value: Option<f64>) {
        self.scalars[id] = value.unwrap_or(0.0);
        self.valid[id] = u8::from(value.is_some());
    }
    #[inline]
    fn write_bands(&mut self, id: IndicatorId, value: Option<BollingerBands>) { self.non_scalar.as_mut().expect("Configured bands").bands[id] = value; }
    #[inline]
    fn write_signal(&mut self, id: IndicatorId, value: Option<bool>) { self.non_scalar.as_mut().expect("Configured signals").signals[id] = value; }
    #[inline]
    fn read_scalar(&self, id: IndicatorId) -> Option<f64> { (self.valid[id] != 0).then(|| self.scalars[id]) }

    #[inline]
    fn evaluate_scalar<T>(&mut self, states: &mut [Indexed<T>], mut update: impl FnMut(&mut T) -> Option<f64>) {
        let Some((start, _)) = states.first() else { return; };
        let start = *start;
        let end = start + states.len();
        // Fusion can remove some slots from a kernel family. A weighted sum
        // compiled to a WMA can also have a different physical output rank.
        if !states.iter().enumerate().all(|(i, (id, _))| *id == start + i) {
            for (id, state) in states { self.write_scalar(*id, update(state)); }
            return;
        }
        // Kernel-group order was compiled into the output layout, so the
        // destination is contiguous and each group needs only one range check.
        for (((_, state), value), valid) in states.iter_mut().zip(&mut self.scalars[start..end]).zip(&mut self.valid[start..end]) {
            let output = update(state);
            *value = output.unwrap_or(0.0);
            *valid = u8::from(output.is_some());
        }
    }
}

#[inline]
fn evaluate<T, O: OutputWriter>(states: &mut [Indexed<T>], current: &mut O, update: impl FnMut(&mut T) -> Option<f64>) {
    current.evaluate_scalar(states, update);
}

impl KernelGroup {
    #[inline]
    fn update<O: OutputWriter>(&mut self, bar: &Bar, history: &BarHistory, current: &mut O) {
        match self {
            Self::Atr(states) => evaluate(states, current, |state| state.update(bar)),
            Self::Highest(states) => evaluate(states, current, |state| state.update(bar.high)),
            Self::Lowest(states) => evaluate(states, current, |state| state.update(bar.low)),
            Self::Roc(states) => evaluate(states, current, |period| rate_of_change(history.close(), *period)),
            Self::Bands(states) => {
                for (id, state) in states { current.write_bands(*id, state.update(bar.close)); }
            }
            Self::Vwap(states) => evaluate(states, current, |state| state.update(bar)),
            Self::Weighted(states) => evaluate(states, current, |weights| weighted_sum(history.close(), weights)),
        }
    }
}

/// Stateful, allocation-free eager indicator updates for one instrument.
pub struct IndicatorState<O> {
    history: BarHistory,
    price_kernels: PriceKernels,
    kernels: Vec<KernelGroup>,
    fused_windows: Vec<FusedWindowKernel>,
    crossing: Option<Box<CrossingState<O>>>,
    current: O,
}

struct CrossingState<O> { dependencies: Vec<Crossing>, previous: O }

pub type InstrumentIndicators = IndicatorState<Vec<IndicatorValue>>;
pub type CompactInstrumentIndicators = IndicatorState<IndicatorFrame>;

impl<O> IndicatorState<O> {
    pub fn history(&self) -> &BarHistory { &self.history }
}

impl InstrumentIndicators {
    pub fn values(&self) -> &[IndicatorValue] { &self.current }

    /// Supply fields declared by the plan. Unrequested bar fields are ignored.
    /// The returned values are valid until the next update. The event producer
    /// uses dedicated reusable snapshots for cross-thread delivery.
    #[inline]
    pub fn update(&mut self, bar: Bar) -> &[IndicatorValue] {
        self.update_inner(bar);
        &self.current
    }

    /// Dedicated snapshot producers use this path from their first observation.
    /// Only crossover input history stays in the producer. The supplied owned
    /// buffer receives the complete new output directly from the kernels.
    #[inline]
    pub(crate) fn update_snapshot(&mut self, bar: Bar, output: &mut Vec<IndicatorValue>) {
        debug_assert_eq!(output.len(), self.current.len());
        update_kernels(&mut self.history, &mut self.price_kernels, &mut self.kernels,
                       &mut self.fused_windows, bar, output);
        if let Some(crossing) = &mut self.crossing {
            crossing.evaluate(output);
            for &(_, left, right) in &crossing.dependencies {
                crossing.previous[left] = output[left];
                crossing.previous[right] = output[right];
            }
        }
    }
}

impl CompactInstrumentIndicators {
    pub fn values(&self) -> &IndicatorFrame { &self.current }

    #[inline]
    pub fn update(&mut self, bar: Bar) -> &IndicatorFrame {
        self.update_inner(bar);
        &self.current
    }
}

impl<O> IndicatorState<O> {
    #[inline]
    fn update_inner(&mut self, bar: Bar) where O: OutputWriter {
        if let Some(crossing) = &mut self.crossing {
            std::mem::swap(&mut crossing.previous, &mut self.current);
        }
        update_kernels(&mut self.history, &mut self.price_kernels, &mut self.kernels,
                       &mut self.fused_windows, bar, &mut self.current);
        if let Some(crossing) = &mut self.crossing {
            crossing.evaluate(&mut self.current);
        }
    }

}

#[inline(always)]
fn update_kernels<O: OutputWriter>(
    history: &mut BarHistory, price_kernels: &mut PriceKernels, kernels: &mut [KernelGroup],
    fused_windows: &mut [FusedWindowKernel], bar: Bar, output: &mut O,
) {
    history.push(bar);
    price_kernels.update(bar.close, output);
    for group in kernels {
        group.update(&bar, history, output);
    }
    for window in fused_windows {
        window.update(&bar, history, output);
    }
}

impl<O: OutputWriter> CrossingState<O> {
    #[inline]
    fn evaluate(&self, current: &mut O) {
        for &(id, left, right) in &self.dependencies {
            let value = match (self.previous.read_scalar(left), self.previous.read_scalar(right),
                               current.read_scalar(left), current.read_scalar(right)) {
                (Some(a), Some(b), Some(c), Some(d)) => Some(a <= b && c > d),
                _ => None,
            };
            current.write_signal(id, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn n(value: usize) -> NonZeroUsize { NonZeroUsize::new(value).unwrap() }

    fn request(spec: IndicatorSpec, usage: IndicatorUsage) -> IndicatorRequest { IndicatorRequest { spec, usage } }

    fn bar(i: i64, close: f64) -> Bar {
        Bar { timestamp_ns: i, open: close, high: close + 1.0, low: close - 1.0, close, volume: 10.0 }
    }

    #[test]
    fn close_only_plan_and_optional_outputs_are_eager() {
        let plan = IndicatorPlan::new(vec![
            request(IndicatorSpec::Ema(n(3)), IndicatorUsage::Strategy),
            request(IndicatorSpec::RateOfChange(n(2)), IndicatorUsage::Optional),
        ]).unwrap();
        assert_eq!(plan.input_columns(), Columns::CLOSE);
        let mut indicators = plan.instantiate();
        assert_eq!(indicators.history().allocated_value_bytes(), 48);
        assert_eq!(indicators.update(bar(0, 10.0))[0], IndicatorValue::Scalar(10.0));
        assert_eq!(indicators.update(bar(1, 12.0))[1], IndicatorValue::Unavailable);
        let values = indicators.update(bar(2, 14.0));
        assert_eq!(values[0], IndicatorValue::Scalar(12.5));
        assert!((values[1].as_scalar().unwrap() - 40.0).abs() < 1e-10);
        assert!(indicators.history().high().is_empty());
        assert_eq!(indicators.history().close(), &[10.0, 12.0, 14.0]);
    }

    #[test]
    fn dependencies_and_unions_are_resolved_during_planning() {
        let plan = IndicatorPlan::new(vec![
            request(IndicatorSpec::Ema(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::Sma(n(2)), IndicatorUsage::Optional),
            request(IndicatorSpec::CrossAbove { left: 0, right: 1 }, IndicatorUsage::Strategy),
            request(IndicatorSpec::BarVwap(n(2)), IndicatorUsage::Optional),
        ]).unwrap();
        assert_eq!(plan.input_columns(), Columns::HIGH | Columns::LOW | Columns::CLOSE | Columns::VOLUME);
        assert!(plan.requests()[..3].iter().all(|request| request.usage == IndicatorUsage::Strategy));
        assert_eq!(plan.requests()[3].usage, IndicatorUsage::Optional);
        let mut set = plan.instantiate();
        assert_eq!(set.update(bar(0, 10.0))[2], IndicatorValue::Unavailable);
        assert_eq!(set.update(bar(1, 8.0))[2], IndicatorValue::Unavailable);
        assert_eq!(set.update(bar(2, 7.0))[2], IndicatorValue::Signal(true));
        assert!(set.values()[3].as_scalar().is_some());
    }

    #[test]
    fn invalid_forward_dependency_is_rejected() {
        let result = IndicatorPlan::new(vec![request(IndicatorSpec::CrossAbove { left: 1, right: 0 }, IndicatorUsage::Strategy)]);
        assert_eq!(result.unwrap_err(), PlanError::InvalidDependency(0));
    }

    #[test]
    fn compact_frame_preserves_ids_and_all_indicator_values() {
        let plan = IndicatorPlan::new(vec![
            request(IndicatorSpec::Rsi(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::Ema(n(2)), IndicatorUsage::Optional),
            request(IndicatorSpec::BollingerBands { period: n(3), deviations: 2.0 }, IndicatorUsage::Optional),
            request(IndicatorSpec::Sma(n(4)), IndicatorUsage::Optional),
            request(IndicatorSpec::CrossAbove { left: 1, right: 3 }, IndicatorUsage::Strategy),
            request(IndicatorSpec::HighestHigh(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::LowestLow(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::BarVwap(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::RateOfChange(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::Atr(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::WeightedMovingAverage(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::WeightedSum(Arc::from([0.2, 0.3, 0.5])), IndicatorUsage::Optional),
        ]).unwrap();
        let mut legacy = plan.instantiate();
        let mut compact = plan.instantiate_compact();
        for i in 0..200 {
            let bar = bar(i, 100.0 + (i % 7) as f64);
            let expected = legacy.update(bar);
            let actual = compact.update(bar);
            assert_eq!(actual.len(), expected.len());
            for (id, &value) in expected.iter().enumerate() {
                assert_eq!(actual.get(id), Some(value));
            }
        }
    }

    #[test]
    fn compiler_fuses_only_compatible_selected_windows() {
        let weights: Arc<[f64]> = Arc::from([1.0 / 6.0, 2.0 / 6.0, 3.0 / 6.0]);
        let plan = IndicatorPlan::new(vec![
            request(IndicatorSpec::HighestHigh(n(3)), IndicatorUsage::Optional),
            request(IndicatorSpec::LowestLow(n(3)), IndicatorUsage::Strategy),
            request(IndicatorSpec::WeightedMovingAverage(n(3)), IndicatorUsage::Strategy),
            request(IndicatorSpec::WeightedSum(weights), IndicatorUsage::Optional),
            request(IndicatorSpec::WeightedSum(Arc::from([0.2, 0.6, 0.2])), IndicatorUsage::Optional),
            request(IndicatorSpec::Sma(n(5)), IndicatorUsage::Strategy),
        ]).unwrap();
        assert_eq!(plan.fused_window_count(), 1);
        assert_eq!(plan.fused_indicator_count(), 4);
        assert_eq!(plan.input_columns(), Columns::HIGH | Columns::LOW | Columns::CLOSE);
        let mut state = plan.instantiate();
        for (row, price) in [1.0, 3.0, 5.0].into_iter().enumerate() {
            state.update(bar(row as i64, price));
        }
        assert_eq!(state.values()[0], IndicatorValue::Scalar(6.0));
        assert_eq!(state.values()[1], IndicatorValue::Scalar(0.0));
        assert_eq!(state.values()[2], state.values()[3]);
        assert_eq!(state.values()[4], IndicatorValue::Scalar(3.0));
        assert_eq!(state.values()[5], IndicatorValue::Unavailable);
    }

    #[test]
    fn extrema_only_fusion_does_not_require_closing_prices() {
        let plan = IndicatorPlan::new(vec![
            request(IndicatorSpec::HighestHigh(n(2)), IndicatorUsage::Strategy),
            request(IndicatorSpec::LowestLow(n(2)), IndicatorUsage::Optional),
        ]).unwrap();
        assert_eq!(plan.input_columns(), Columns::HIGH | Columns::LOW);
        let mut state = plan.instantiate();
        state.update(bar(0, 12.0));
        assert_eq!(state.update(bar(1, 10.0)), &[IndicatorValue::Scalar(13.0), IndicatorValue::Scalar(9.0)]);
        assert!(state.history().close().is_empty());
    }
}
