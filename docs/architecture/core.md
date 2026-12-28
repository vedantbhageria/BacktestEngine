# Core: events, queue, market state, strategies, indicators

Crate `backtest_engine`, folder `src/`. No dependencies. Start at [README.md](README.md) for the system map.

## Modules

An arrow means "uses".

```mermaid
flowchart TB
  sandbox --> event_engine & execution & market & portfolio & risk & spsc
  event_engine --> execution & history & indicator_plan & look_back & margin & market & order & portfolio & risk & spsc
  execution --> event_engine & history & market & order & portfolio
  risk --> margin & order & portfolio
  portfolio --> active_slots & margin & market & order
  order --> margin & market & order_archive & portfolio
  order_archive --> active_slots
  indicator_plan --> derived & history & indicators & rolling
  derived --> history & indicator_plan & indicators & rolling
  rolling --> history & indicators
  look_back --> history & indicator_plan & market
  market --> history & indicator_plan
  indicators --> history
```

`active_slots` is private. `order_archive` is a private submodule of `order`. Three pairs refer to each other: `event_engine` drives the simulator while `ExecutionError` wraps `EventError`; `portfolio` reads orders while `OrderActions` lends the portfolio to the strategy; `derived` is part of the plan in its own file.

## Main types

```mermaid
classDiagram
  class MarketRegistry {
    markets() slice of Arc MarketDefinition
    market_id(name)
    instrument(market, symbol) InstrumentId
  }
  class InstrumentId {
    market u32
    slot u32
  }
  class IndicatorProducer {
    states per market and slot
    fill_opens() fill_candles() fill_trades()
  }
  class SnapshotBlock {
    batches fixed boxed slice
    len
    append(fill)
  }
  class SnapshotBatch {
    timestamp_ns
    events Vec MarketBar
    snapshots Vec of Vec IndicatorValue
    indicator_count
  }
  class CentralEventEngine {
    markets Vec MarketState
    stats EngineStats
    strategy S
    orders OrderEngine
    portfolio Option
    risk Option
    look_back Option
    process_with_simulator()
    process_order_report()
    next_order_command()
  }
  class MarketState {
    bars BarColumns
    trades TradeColumns
    quotes QuoteColumns
    latest indicator rows
    active
  }
  class Strategy {
    <<trait>>
    on_snapshot(view, orders)
    look_back() usize
    on_order_update(update, orders)
    on_quote(instrument, quote, orders)
  }
  class OrderEngine
  class PortfolioEngine
  class RiskEngine
  class LookBack
  class ExecutionSimulator
  IndicatorProducer --> SnapshotBatch : fills
  SnapshotBlock *-- SnapshotBatch
  CentralEventEngine --> SnapshotBlock : processes
  CentralEventEngine *-- MarketState
  CentralEventEngine *-- Strategy
  CentralEventEngine *-- OrderEngine
  CentralEventEngine *-- PortfolioEngine
  CentralEventEngine *-- RiskEngine
  CentralEventEngine *-- LookBack
  CentralEventEngine ..> ExecutionSimulator : borrows for each call
  MarketRegistry --> InstrumentId
```

The simulator is **not** a field of the engine. The caller owns both and passes the simulator to every `process_*_with_simulator` call. `process` and `process_block` run without one: they mark, install and dispatch, and orders stay in the command list.

### Market data in the engine (`src/market.rs`)

- `MarketRegistry` is immutable and shared through `Arc`. `MarketRegistry::new` refuses `EmptyName`, `DuplicateMarket`, `DuplicateInstrument`, `TooManyMarkets`, `TooManyInstruments`.
- `MarketState` keeps one column per field, indexed by slot. Candles, trades and quotes have separate timestamps and validity, so a trade never changes the latest candle.
- `latest` is the last indicator row of each instrument. `active` is a work column: the batch position of an instrument's last event, `usize::MAX` when none.
- `opening_price` is a separate column, set by opening events only.

## Threads and ownership of a candle backtest

```mermaid
flowchart LR
  subgraph t1["reader thread"]
    s["Source::stream, one per instrument"]
  end
  subgraph t2["producer thread"]
    p["IndicatorProducer<br/>indicator state of every instrument"]
  end
  subgraph q["spsc queue: 8 slots"]
    b["SnapshotBlock<br/>up to 64 batches each"]
  end
  subgraph t3["calling thread"]
    e["CentralEventEngine<br/>MarketState, OrderEngine, PortfolioEngine,<br/>RiskEngine, LookBack, strategy"]
    x["ExecutionSimulator"]
  end
  subgraph t4["order-archive thread, slots mode only"]
    a["scratch file"]
  end
  s -- "chunks of 2048 candles,<br/>sync_channel(0)" --> p
  p -- "publish" --> b
  b -- "receive_mut" --> e
  e <--> x
  e -- "finished orders" --> a
```

Opening and closing are separate timestamps, so 64 timestamps are 32 candles. Buffers are allocated once and swapped, not copied: after `on_snapshot` the engine swaps each instrument's final indicator row into `MarketState` and gives the older row back to the queue.

## Queue (`src/spsc.rs`)

| Property | Value |
|---|---|
| Capacity | power of two, otherwise `InvalidCapacity`; the app also requires at least 2 |
| Slots | made once by the `make` closure, then filled in place |
| Order | Release store of the position, Acquire load on the other side; each side caches the other's position |
| Layout | each `Endpoint` is aligned to 128 bytes |
| Waiting | `WaitPolicy::Spin`, `Yield`, or `Adaptive { spin_attempts, yield_attempts }`, which then parks on a condition variable. Default 128 and 32 |
| `publish` | waits for a free slot; `PublishError::Disconnected` if the consumer is gone, `Fill` if the closure failed; a failed fill publishes nothing |
| `try_publish` | returns `None` at once when full; used by the live hub |
| `receive`, `receive_mut` | wait for data; after the producer is dropped they drain the queue, then return `None` |

```mermaid
stateDiagram-v2
  [*] --> Spinning : queue full or empty
  Spinning --> Yielding : spin_attempts used
  Yielding --> Parked : yield_attempts used
  Spinning --> Ready : other side moved
  Yielding --> Ready : other side moved
  Parked --> Ready : notify after the other side publishes, reads or closes
  Ready --> [*]
```

Parking sets `waiting`, then checks again under the lock, so a notification between check and sleep is not lost.

## Batches and blocks

- `SnapshotBatch` holds the events of **one timestamp**. All events of a batch are of one group: all openings, all candles or all trades. The engine looks at the first event only (`is_opening`, `is_candles`).
- `SnapshotBlock` is one queue slot with up to `timestamps_per_block` batches. A partly filled block may be published.
- `SnapshotBlockProducer::publish` publishes the completed part even if a later append fails, because the indicators have already advanced for it. It then returns the error. It never publishes an empty block.
- `IndicatorProducer::validate` checks the whole batch before any indicator moves: `EmptyBatch`, `BatchCapacity`, `IndicatorLayout`, `OutOfOrder`, `UnknownInstrument`, `TimestampMismatch`.
- One batch may hold several events of one instrument, such as trades with equal time. The simulator and look-back see each; `MarketState` keeps the last.

| Producer call | `ObservationKind` | Advances indicators | Seen by `on_snapshot` |
|---|---|---|---|
| `fill_opens` | `CandleOpen` | no | no |
| `fill`, `fill_candles` | `Candle { start_ns }` | yes | yes |
| `fill_trades` | `Trade { quantity_known, aggressor }` | yes, with a bar whose four prices are the trade price | yes |

An unknown trade quantity is stored as volume 0 with `quantity_known` false.

## Order of events: one batch

`CentralEventEngine::process_with_simulator` in `src/event_engine.rs`. This order is the contract of the engine.

```mermaid
sequenceDiagram
  autonumber
  participant C as Caller
  participant E as CentralEventEngine
  participant R as RiskEngine
  participant P as PortfolioEngine
  participant M as MarketState
  participant X as ExecutionSimulator
  participant O as OrderEngine
  participant S as Strategy
  C->>E: process_with_simulator(batch, simulator)
  E->>E: validate_batch
  E->>X: validate_open, validate_candle or validate_trade for every event
  Note over E,X: Any error up to here leaves all state unchanged
  E->>R: before_event: new UTC day, loss floor
  E->>P: mark every instrument at the event's close
  E->>M: install_batch: columns, clock, counters
  loop each event, in batch order
    E->>X: open, candle or trade
    loop each waiting order that can fill
      X->>E: Execute callback(order, fill, time)
      E->>P: affordable_fill
      E->>O: Fill report, process_order_report
      O-->>S: on_order_update
      E-->>X: CashDecision
    end
    E->>O: other simulator reports, such as Cancelled
  end
  alt candles or trades
    E->>E: LookBack push
    E->>S: on_snapshot(view, orders)
    S->>O: submit or cancel: queued as commands
    E->>M: swap in the latest indicator rows
  else opening prices
    Note over E,S: The strategy is not called
  end
  loop each command, oldest first
    E->>R: check
    E->>P: reserve_with_quote
    E->>X: handle_command: Accepted, Rejected or Cancelled
    X-->>S: on_order_update
  end
  opt CandleModel SameClose and this batch holds candles
    E->>X: new_order for each order sent in this batch, at this close
    E->>E: dispatch commands sent in answer
  end
```

Consequences to remember:

- Orders already waiting fill **before** the strategy sees the batch.
- The portfolio is marked at the new close before fills of that batch, for every event of the batch.
- An order sent in `on_order_update` joins the same command list and is dispatched in the same call.
- With `SameClose`, orders sent in answer to same-close fills wait for the next candle, so one candle cannot loop.
- One candle is two batches: opening (time = start) and candle (time = end). With `PreviousVolumeAtOpen` market orders fill in the first.

## Order of events: order book

`process_quote_with_simulator` (best bid and ask) and `process_depth_with_simulator` (many levels) share `process_book`.

```mermaid
flowchart TB
  a["validate_market_event and validate_book"] --> b{"both sides have a level?"}
  b -- yes --> c["risk before_event, mark at the middle price"] --> d["update_quote"]
  b -- no --> e["clear_quote"]
  d --> f["clock and event count"]
  e --> f
  f --> g["simulator.book: update levels, fill orders if the configured liquidity is this book type"]
  g --> h["apply reports"]
  h --> i{"quote exists?"}
  i -- yes --> j["strategy.on_quote"] --> k["dispatch commands"]
  i -- no --> k
```

Books do not pass through the queue, the producer or the indicators. No reader for quotes or depth exists: only tests and callers of the library use these functions.

## Strategy interface

```rust
pub trait Strategy {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>);
    fn look_back(&self) -> usize { 0 }
    fn on_order_update(&mut self, _update: &OrderUpdate, _orders: &mut OrderActions<'_>) {}
    fn on_quote(&mut self, _instrument: InstrumentId, _quote: Quote, _orders: &mut OrderActions<'_>) {}
}
```

| `SnapshotView` | Gives |
|---|---|
| `timestamp_ns()` | time of the batch |
| `iter()` | the batch's events as `EnrichedBar { instrument, bar, indicators, kind }` |
| `bar(id)`, `close(id)` | latest candle of any instrument, also those not in this batch |
| `market(id)`, `markets()` | all columns |
| `past(id, ago)` | `PastSnapshot` with bar and indicators; 0 is the current one; `None` before enough data, beyond `look_back()`, or always when `look_back()` is 0 |
| `history(id)` | past bars as columns; `None` when `look_back()` is 0 |
| `latest_indicators(id)` | current row if the instrument is in this batch, else its last one |
| `portfolio()` | read-only account, if configured |

| `OrderActions` | Does |
|---|---|
| `submit(request)` | makes a `Pending` order and queues a command; returns the `OrderId` |
| `cancel(id)` | sets `cancel_pending`; the order can still fill until the cancel is confirmed |
| `order(id)`, `orders()` | borrow records; in slots mode active orders and the last finished one only |
| `lookup(id)` | copy of any record, also from the scratch file |
| `portfolio()` | read-only account |

`look_back()` is read once, when the engine is built. Callbacks cannot return errors; a strategy must keep its own error and the caller must check it, as `Recorder::error` does in the app.

`CentralEventEngine<S>` is generic, so each strategy type gets its own compiled loop and no virtual call.

## Indicators

One `IndicatorPlan` is compiled per run and instantiated once per instrument. An `IndicatorId` is the position in the request list.

### Compile

```mermaid
flowchart TB
  r["requests: IndicatorSpec and IndicatorUsage"] --> c["check: periods, weights, deviations, constants, nesting"]
  c --> i{"every input is earlier and of the right kind?"}
  i -- no --> bad["PlanError InvalidDependency"]
  i -- yes --> w["point inputs at the first identical request"]
  w --> d["identical to an earlier one? note it in copies"]
  d --> u["inputs of Strategy indicators become Strategy too"]
  u --> f["compile_windows: two or more window indicators of one period become one FusedWindowPlan"]
  f --> h["history capacity: longest need, plus one for RSI, rate of change and fused windows"]
  h --> p["IndicatorPlan"]
  p --> n["instantiate, once per instrument"]
  n --> s["InstrumentIndicators"]
```

Inputs must be scalars, except that `Band` needs Bollinger Bands. `CrossAbove` and `Compare` give signals and cannot be inputs. `IndicatorUsage::Optional` is recorded but everything is calculated on every update.

### Update order for one bar

`InstrumentIndicators::update_into`:

```mermaid
flowchart LR
  a["1 push bar into BarHistory"] --> b["2 PriceKernels: SMA, EMA, RSI, WMA"]
  b --> c["3 KernelGroup: ATR, highest, lowest, rate of change, bands, VWAP, weighted sum"]
  c --> d["4 fused windows"]
  d --> e["5 DerivedKernels in request order"]
  e --> f["6 crossovers"]
  f --> g["7 copies"]
```

Steps 2 to 4 do not read each other. Step 5 may read 2 to 5. Crossovers keep the previous value of both inputs in `CrossingState`.

### Kinds

| `IndicatorSpec` | Value | First value after | Notes |
|---|---|---|---|
| `Sma(n)` | scalar | n bars | |
| `Ema(n)` | scalar | 1 bar | alpha 2/(n+1), starts at the first price; strategies must wait themselves |
| `Rsi(n)` | scalar | n+1 bars | Wilder smoothing |
| `Atr(n)` | scalar | n bars | Wilder; first true range is high minus low |
| `WeightedMovingAverage(n)` | scalar | n bars | linear weights |
| `HighestHigh(n)`, `LowestLow(n)` | scalar | n bars | monotone queues |
| `RateOfChange(n)` | scalar | n+1 bars | |
| `BollingerBands { period, deviations }` | bands | period | population standard deviation |
| `BarVwap(n)` | scalar | n bars | typical price times volume |
| `WeightedSum(weights)` | scalar | number of weights | |
| `CrossAbove { left, right }` | signal | 2 values of both | true when left was at or below right and is now above |
| `Price(field)` | scalar | 1 bar | |
| `Band { input, line }` | scalar | with its input | |
| `Nested { input, indicator }` | as `indicator` | counts the input's values | made with `IndicatorSpec::on`; ATR and VWAP cannot be nested |
| `Math { op, left, right }` | scalar | with its inputs | not finite becomes `Unavailable` |
| `Compare { op, left, right }` | signal | with its inputs | |
| `Custom { inputs, definition }` | scalar | the indicator decides | Rust code, one number |

`IndicatorValue` is `Unavailable`, `Scalar`, `Bands` or `Signal`. A derived indicator with an unavailable input gives `Unavailable` and keeps its state unchanged.

Running sums in `src/rolling.rs` are recalculated every `REBASE_INTERVAL` (1024) updates to stop rounding errors from growing.

### Custom indicators

```mermaid
classDiagram
  class CustomIndicator {
    <<trait>>
    columns() HistoryColumns
    history() usize
    start() Box CustomState
  }
  class CustomState {
    <<trait>>
    update(input) Option f64
  }
  class CustomInput {
    bar
    inputs slice of f64
    prices(field) slice
  }
  class CustomDefinition {
    Arc of CustomIndicator
  }
  CustomDefinition --> CustomIndicator
  CustomIndicator --> CustomState : one per instrument
  CustomState ..> CustomInput
```

- `CustomInput::prices` panics if the column was not declared in `columns()`.
- Two custom requests are identical only if they share the same `CustomDefinition` and inputs.
- The app cannot select or draw custom indicators, and results are not shared between strategies. Full guide: [custom-indicators.md](../custom-indicators.md).

## History

- `RingBuffer` and `BarHistory` store every value twice, at distance `capacity`, so any window is one contiguous slice.
- `BarHistory::with_columns` allocates only the columns the plan asked for.
- `LookBack` belongs to the consumer and holds `look_back() + 1` bars and indicator rows per instrument. It is separate because the producer is already up to a full queue ahead.

## Errors

| Type | Variants |
|---|---|
| `EventError` | `EmptyBatch`, `BatchCapacity`, `IndicatorLayout`, `UnknownInstrument`, `TimestampMismatch`, `OutOfOrder`, `Portfolio` |
| `PlanError` | `InvalidLookback`, `InvalidDeviation`, `InvalidWeights`, `InvalidDependency`, `InvalidNesting`, `InvalidConstant`; each names the indicator |
| `MarketError` | the registry errors above, `UnknownInstrument`, `OutOfOrder` |
| `ExecutionError` | `InvalidConfiguration`, `InvalidMarketData`, `UnknownInstrument`, `UnknownOrder`, `TimeOverflow`, and wrapped `Order`, `Event`, `Market` |

An error during processing ends the run. There is no way to resume an engine in the middle of a batch.

More detail: [engine-architecture.md](../engine-architecture.md), [engine-memory-map.md](../engine-memory-map.md).
