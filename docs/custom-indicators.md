# Custom indicators

An indicator can read prices or other indicators. Each instrument calculates
every distinct indicator once per candle or trade, and anything that names it
reuses that value.

```mermaid
flowchart TD
    Close --> E12[EMA 12] --> M[MACD line]
    Close --> E26[EMA 26] --> M
    M --> S[Signal: EMA 9]
    M --> H[Histogram]
    S --> H
    E12 --> C[Custom indicator]
```

`IndicatorPlanBuilder::add` returns the ID of the indicator. Use it as an input
of a later one, and in the strategy as `event.indicators[id]`.

```rust
use backtest_engine::derived::{MathOp, Operand::Indicator};
use backtest_engine::indicator_plan::{IndicatorPlanBuilder, IndicatorSpec};

let n = |period| std::num::NonZeroUsize::new(period).unwrap();
let mut plan = IndicatorPlanBuilder::default();
let fast = plan.add(IndicatorSpec::Ema(n(12)));
let slow = plan.add(IndicatorSpec::Ema(n(26)));
let macd = plan.add(IndicatorSpec::Math { op: MathOp::Subtract, left: Indicator(fast), right: Indicator(slow) });
let signal = plan.add(IndicatorSpec::Ema(n(9)).on(macd));
let histogram = plan.add(IndicatorSpec::Math { op: MathOp::Subtract, left: Indicator(macd), right: Indicator(signal) });
let plan = plan.build().unwrap();
```

| Building block | Use |
|---|---|
| `spec.on(id)` | Any built-in indicator except ATR and VWAP, reading another indicator instead of the close |
| `Price` | Open, high, low, close or volume as an input |
| `Band` | The upper, middle or lower line of Bollinger Bands as an input |
| `Math` | Add, subtract, multiply or divide two indicators, or one and a constant |
| `Compare`, `CrossAbove` | A true or false signal. Signals cannot be inputs |
| `Custom` | Your own Rust code |

## Your own code

`CustomIndicator` says what the code needs. `CustomState` holds the running
values of one instrument. This one is the candle's range compared with an ATR:

```rust
use backtest_engine::derived::{CustomDefinition, CustomIndicator, CustomInput, CustomState};
use backtest_engine::history::HistoryColumns;
use backtest_engine::indicator_plan::{IndicatorPlanBuilder, IndicatorSpec};

struct RangeRatio;
struct RangeRatioState;

impl CustomIndicator for RangeRatio {
    fn columns(&self) -> HistoryColumns { HistoryColumns::HIGH | HistoryColumns::LOW }
    fn start(&self) -> Box<dyn CustomState> { Box::new(RangeRatioState) }
}

impl CustomState for RangeRatioState {
    fn update(&mut self, input: &CustomInput<'_>) -> Option<f64> {
        Some((input.bar.high - input.bar.low) / input.inputs[0])
    }
}

let n = |period| std::num::NonZeroUsize::new(period).unwrap();
let mut plan = IndicatorPlanBuilder::default();
let atr = plan.add(IndicatorSpec::Atr(n(14)));
let ratio = plan.add(IndicatorSpec::Custom { inputs: vec![atr], definition: CustomDefinition::new(RangeRatio) });
let smooth = plan.add(IndicatorSpec::Ema(n(5)).on(ratio));
let plan = plan.build().unwrap();
```

For past prices, return the number of candles from `history` and read them with
`input.prices(PriceField::High)`, oldest first.

## Rules

- Inputs must come earlier in the plan, so loops are impossible. The plan
  reports an error for a missing or unsuitable input.
- While an input is unavailable, so is everything that reads it, and that
  candle is not counted. An SMA 3 of an RSI 14 starts two candles after the RSI.
- NaN and infinity, such as a division by zero, count as unavailable.
- Built-in indicators match when their settings and inputs are the same. Custom
  ones match when they also share one `CustomDefinition`; clone it to reuse it.
- A custom indicator returns one number.
- Separate strategies do not share results.
