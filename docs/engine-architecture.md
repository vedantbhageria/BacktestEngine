# Backtest and live-testing engine

For a detailed map with diagrams of every part, see [architecture/README.md](architecture/README.md).

The core is a Rust library. Each independent strategy instance owns its consumer-side market state, strategy variables, order book and simulated execution state. Historical replay and live testing use the same market event, strategy and execution-report interfaces.

## The standalone app

The app in [`charting`](../charting/README.md) is one Rust process on the user's
computer. It reads every setting from `backtest.toml`, runs the engine described
here, and serves the dashboard over local HTTP. There is no gateway or second
machine. The charting guide maps each module to its job.

| Part | Owns |
|---|---|
| Control panel | Reading, checking and combining settings into one plan per run |
| Data manager | Finding instruments and opening a shared minute grid |
| Strategy manager | The list of strategies and how each one starts |
| Sandbox builder | Turning settings into the engine's `SandboxSettings` |
| Replay | The reader, producer and consumer threads of one run |
| Recorder | Counts, and chart and account history when requested |
| Saved runs | Each run's account history as Parquet files, and reading it back |
| Run manager | The order of these steps, run slots, logging and stored results |

## Runtime data flow

```mermaid
flowchart TD
    Disk["Parquet files<br/>compressed columns, row-group base times"] --> Load["Arrow record batches / native Rust columns"]
    Load --> Merge["Chronological scheduler<br/>per-instrument cursors and timestamp buckets"]
    Cache["Cached bucket index"] --> Merge
    subgraph T1["Producer thread"]
        Merge --> History["Selected OHLCV ring buffers"]
        History --> Indicators["Compiled and fused indicator kernels"]
        Indicators --> Snapshots["Reusable timestamp batch<br/>instrument IDs, market observations, indicator buffers"]
    end
    Snapshots --> FIFO["Bounded SPSC FIFO<br/>reusable multi-timestamp blocks"]
    subgraph T2["Central consumer thread"]
        FIFO --> Market["Per-market SoA state"]
        Market --> Simulator["Execution simulator<br/>already-working orders"]
        Simulator --> Orders["Order lifecycle engine"]
        Market --> Strategy["Strategy context<br/>SnapshotView"]
        Orders --> Strategy
        Strategy -->|OrderRequest| Orders
        Orders -->|OrderCommand| Limits["Risk limits<br/>order value, position value, daily loss"]
        Limits -->|Within limits| Risk["Margin reservation gate"]
        Risk -->|Approved command| Simulator
        Risk -.->|"Approved command, same_close only"| Again["Execution simulator again<br/>orders just sent, at this close"]
        Again -.-> Orders
        Orders -->|Validated fill / terminal report| Portfolio["Portfolio and collateral accounts"]
        Portfolio --> Limits
        Portfolio --> Risk
    end
    Books["Ordered quote and depth updates"] --> Market
    Books --> Simulator
    Broker["Observed broker reports<br/>adapter pending"] -.-> Orders
```

## Live data flow

The [`live_data`](../live_data/README.md) crate gives each strategy its own queue. A strategy thread runs the same indicators, engine and simulator as a backtest. A slow or stopped strategy is disconnected, so it cannot delay the feed, the recorder or other strategies.

Exchange connections send events to the feed from any number of threads. The feed holds each event for a short time (250 ms by default) and releases them in the order a replay would use. It has been tested with 800 instruments and 100,000 trades a second.

```mermaid
flowchart LR
    Streams["Exchange connections<br/>pending"] -.-> Feed["Feed<br/>sorts events, removes repeats"]
    Feed --> Hub["Hub<br/>checks and numbers events"]
    Hub --> Q1["SPSC FIFO"] --> S1["Strategy thread 1<br/>indicators, engine, simulator"]
    Hub --> Q2["SPSC FIFO"] --> S2["Strategy thread 2"]
    Hub --> Q3["SPSC FIFO"] --> Recorder["Recorder thread<br/>append-only log per UTC day"]
    Recorder --> Convert["Converter thread"] --> Parquet["Parquet candles and ticks"]
    Parquet --> Replay["Later backtests"]
```

## Storage and data representations

| Stage | Data representation and transfer |
|---|---|
| Historical storage | The synthetic minute dataset has one Parquet file per instrument and month, compressed with ZSTD. The [`market_data`](../market_data/README.md) crate defines the folders and formats for candles and ticks. UTC row-group base timestamps are in file metadata, while individual rows use 32-bit millisecond offsets. Prices and quantities are scaled integers on disk. |
| Data loading | The Rust benchmark reads Parquet through Arrow record batches, verifies offsets, and converts selected numerical columns to native `Vec<f64>` arrays. Dense minute replay packs known chronological bars in RAM. Parallel production loading remains future integration work. |
| Event scheduling | The sparse scheduler prototype merges per-instrument timestamp streams using a min-heap. The cached schedule records the instrument and timestamp-bucket boundary in one byte per event for the 100-instrument benchmark. The tick execution benchmark reads that same index and follows per-instrument cursors. |
| Instrument identity | `InstrumentId` contains an unsigned 32-bit market ID and local instrument slot. Market and symbol names resolve to these IDs during setup. |
| Input event | Opening-price event with its timestamp, completed candle with start and end time, or trade with time, price, quantity availability and optional aggressor side. Runtime timestamps are signed 64-bit nanoseconds and indicator inputs use 64-bit floating-point values. Completed candles and trades update indicators. The opening event carries only the opening price. |
| Indicator history | Per-instrument fixed-capacity mirrored ring buffers maintain only the selected columns. Compatible indicators are fused by the plan and calculated incrementally. Indicators can read other indicators, and identical requests are calculated once. See [custom indicators](custom-indicators.md). The existing full benchmark evaluates 14 indicators. |
| Indicator snapshot | Owned preallocated vector of `IndicatorValue`, which represents scalar values, bands, boolean signals and warm-up values. Indicator kernels write directly into the vector. |
| Thread handoff | The producer publishes a reusable block containing one or more complete candle or trade timestamp buckets to the bounded in-process SPSC FIFO. Acquire/release atomics protect slot reuse. The consumer processes each timestamp independently in order and retains its latest indicator buffers by swapping vector handles with the timestamp slot. Blocks may be partially filled, including immediate live delivery and the final replay block. |
| Market state | Each market owns separate contiguous arrays for OHLCV, trades, bid/ask, per-stream timestamps, validity and latest indicator buffer handles. Only affected instrument slots are updated. Quote and depth updates enter the central consumer through the ordered book-event APIs. |
| Strategy | Borrows the current `SnapshotView` and indexed market state. Orders are submitted through `OrderActions`. Separate strategy instances have independent state, even when their source data is shared. |
| Strategy look-back | Optional and off by default. A strategy that returns a non-zero `look_back` gets a consumer-owned `BarHistory` and indicator rows for each instrument. The consumer appends each completed candle or trade immediately before the strategy callback, so entries never come from the producer's read-ahead. `SnapshotView::past` returns one earlier snapshot and `SnapshotView::history` returns contiguous price columns. |
| Order command | `OrderRequest` stores instrument ID, side, integer quantity in lots and market or limit order type. The order engine allocates a stable order ID and emits a FIFO of submit/cancel commands. |
| Simulator | Working orders are held in per-instrument queues. The simulator takes one current market observation at a time, applies the configured latency and available liquidity model, and emits normalized reports. |
| Order report | `ExecutionReport` contains order ID, per-order sequence, event timestamp and report type. A fill carries its integer price in ticks and quantity in lots. The central order engine validates the report, updates cumulative filled quantity and exact integer notional, and invokes strategy order-status callbacks. |
| Portfolio | Consumer-owned SoA position columns store signed lots, integer cost basis, marks, realized and unrealized P&L, fees and pending exposure. Cash, valuation, reserved cash and margin are maintained incrementally in fixed-point collateral-account units. |
| Margin | Each instrument resolves to a collateral account and a configured cash, fixed, progressive-tier or scenario margin model. Initial and maintenance requirements and pending-order reservations update by affected instrument or risk group. |

### Order retention

Full history keeps all order records in submission order. For long replays,
[slot order storage](order-retention.md) keeps working orders and reservations
in memory and stages terminal records in a temporary file keyed by stable ID.
The simulator retains FIFO priority independently of the active record layout.
Its [generational slot index](active-slots.md) uses the same order
IDs, with a separate generation check for active orders and reservations.
The optional background writer processes batches in FIFO order and returns
buffers for reuse. Historical reads and final flush wait for all earlier writes.

## Simulated execution

The same simulator and configuration can be used with historical and live observations. The broker-report entry point also supports externally observed execution reports through the same order lifecycle.

- Volume-participation liquidity shares a configurable fraction of a candle or trade's quantity across competing orders for an instrument. Missing trade quantity requires explicit fallback volume. A fixed-lot budget is available.
- Completed-volume candle execution uses the candle at its close. Market orders use the closing reference price and eligible limit orders can use the completed range to establish a possible resting fill.
- Previous-volume-at-open uses previously completed volume and an explicit opening-price event. Execution reports become visible at that opening timestamp. The previous candle's close precedes the next candle's open when their timestamps coincide. A positive latency delays execution until a subsequent eligible observation. At the close, resting limit orders can use the completed range and volume, with opening consumption deducted from the available budget. Market orders in this candle model execute on opening observations.
- Same-close candle execution runs the simulator a second time in the same timestamp, after the risk limits and the margin reservation. It tries only the orders sent during that timestamp, at the close their strategy has just observed. The high and low cannot fill them, because the orders did not exist while the candle formed. Both passes draw on one share of the candle's volume, with orders that were already waiting served first. An order that does not fill waits, as in completed-volume execution. This is optimistic, since a real order arrives after that price, and it requires zero latency. It applies to candles only.
- Best bid/ask liquidity uses the displayed size on the executable side. Depth liquidity walks price levels in order. Repeated unchanged snapshots retain consumed quantities, while displayed-size increases replenish available liquidity.
- Resting limits support touch, strict trade-through and estimated queue-ahead lots. Trade aggressor side is respected when supplied. Within an instrument, working orders consume shared budgets in submission order.
- The spread model supports a fixed percentage or observed quotes with a fixed fallback for trade observations. Slippage can be disabled or set to any valid configurable percentage below 100%; the default is an adverse 0.05% (5 bps) adjustment for liquidity-taking fills. Observed book prices include the spread already.
- Orders become eligible after the configurable latency. In sparse data, the first subsequent eligible observation drives execution. A market order can retain its remainder or cancel immediately after its eligible execution attempt.
- Price conversion rounds adversely to configured integer ticks and respects limit prices. Quantities are expressed in configured integer lots. Candle and trade input values remain floating-point calculation units until that conversion.

## Event ordering

For each timestamp bucket, the consumer first marks the portfolio and installs current market state. Working orders are evaluated, proposed spot-buy fills are checked against actual price affordability, and approved reports are applied immediately. The portfolio commits the corresponding fill or reserve release before the order record and strategy order-status callback. The strategy then observes completed candle or trade snapshots, issues commands and receives acknowledgements or risk rejections. Opening-price events execute eligible working orders and update marks without advancing indicators or invoking the candle strategy. New orders must be within the risk limits and then reserve collateral before they reach the execution provider. Except in same-close candle execution, they cannot consume the same observation that created them.

In same-close execution, every order sent in a timestamp passes the risk limits and the margin reservation before the first of them fills. Cash from a sale therefore cannot pay for a purchase sent at the same moment. Fills are applied one order at a time, in the order of submission. An order that a strategy sends in answer to one of these fills waits for the next candle, so a strategy cannot keep a timestamp from ending.

The outer FIFO publication may contain multiple timestamps, which amortizes synchronization while preserving the inner event ordering. Each timestamp completes its full strategy, execution and accounting cycle before the next begins. All timestamp descriptors and indicator buffers are provisioned before replay. If filling a later timestamp fails, the producer publishes the already completed prefix, so indicator history and consumer replay remain consistent. An empty block is never published.

The historical replay configuration defaults to eight reusable blocks of 64 timestamps (512 buffered timestamps). Live feeds can publish a partial block immediately. The queue supports continuous spinning, yielding, and adaptive waiting. Adaptive waiting spins up to 128 unsuccessful polls, yields up to 32 times, and then parks on a condition variable until the opposite endpoint publishes, releases a slot or closes. The producer and consumer use an atomic readiness handshake to avoid a missed wake-up. Waiting-policy benchmarks compare full strategy replay and isolated saturated/intermittent queue handoffs.

Quote and depth updates use the same consumer and order lifecycle, with dedicated typed central-engine entry points. An ordered feed adapter must supply these events at their proper positions in the timeline. The current synthetic tick benchmark contains prices and timestamps, with missing quantity represented explicitly; it uses configured fallback volume. Quote and depth models are verified using deterministic test fixtures.

## Portfolio and margin

- A configured tick/lot multiplier converts exchange quantities and prices into integer money units of the instrument's collateral account. Weighted-average cost basis is maintained with integer remainder accounting, realized and unrealized P&L, and configurable basis-point fees.
- Fully funded spot purchases reserve cash and fees; sales reserve owned inventory. Positive spot holdings contribute to reported equity, while derivative collateral calculations conservatively use cash and derivative unrealized P&L.
- Fixed rates and progressive tiers calculate marked initial and maintenance margin. Isolated accounts dedicate their collateral to one instrument; cross accounts share collateral across their assigned instruments.
- Pending derivative orders reserve additional worst-case exposure from both outstanding buy and sell quantities. The requirement is recomputed after fills and cancellations, so executing orders in a different order cannot silently release the reserve needed by other working orders.
- Scenario portfolio margin keeps signed per-scenario risk contributions and gross margin floors by account and group. Updates touch the affected scenario vector. Pending orders reserve an unhedged stress bound because a future fill can remove an existing offset. The shocks and floors are user-configured model parameters.
- Reserve admission is common to simulated and externally consumed order commands. An insufficient-funds or margin decision creates a normal rejected order report. Fully funded buy limits reserve their limit price and fees; market buys reserve the observed ask plus a configured buffer, falling back to the last mark. Quote age and reference selection are configurable.
- Optional risk limits run before the reservation. They cap the value of one order, the value of one instrument's position including open orders, and the loss since the start of the UTC day. An order that breaks a limit is rejected with its own reason and changes neither cash nor positions. Orders that only reduce a position always pass. Limits apply when an order is sent, so a later price move can take a position past its cap. Reaching the daily loss blocks new exposure until the next day but does not close positions or cancel working orders.
- Simulated spot buys undergo a second affordability check before consuming liquidity. The cost calculation uses the actual fill price and rounded fee, accounting for other reservations and the account's free margin. A cash shortfall can retain the outstanding order or fill the affordable lots and cancel the remainder, with a distinct cash-cancellation report. Approved fills commit sequentially so competing orders see updated cash. Partial fills reduce cash and fee reserves by the corresponding lots and recalculate pending derivative margin.
- Separate account currencies and money scales are supported. Aggregate equity across currencies requires explicitly supplied FX conversion ratios in reporting-currency units. Maintenance-margin breaches are exposed in account state; forced liquidation rules and exchange-specific funding and settlement schedules remain future work.

## Implemented and pending components

Sandbox Settings is a typed Rust configuration with Execution Conditions (simulator, latency, spread, liquidity, slippage and cash checks), Portfolio and Margin (accounts, units, fees and policies), Risk Limits (one set per account), and Communication (FIFO block size, queue capacity and waiting policy). The app builds it from `backtest.toml`.

| Component | Status |
|---|---|
| Parquet page and timestamp-block layouts | Benchmarked |
| Chronological scheduling and hidden index cache | Benchmarked in the scheduler benchmark only; `tick_replay` merges with a heap |
| Ring buffers and compiled indicator functions | Implemented |
| Zero-copy snapshot handoff | Implemented |
| Per-market SoA entities and central consumer | Implemented |
| Strategy snapshot and order-action interfaces | Implemented |
| Order lifecycle and execution simulator | Implemented |
| Portfolio accounting, fixed-point cash and P&L, fees and pre-trade margin gate | Implemented |
| Cash, fixed, tiered and scenario margin, cross and isolated collateral accounts | Implemented |
| Risk limits on order value, position value and daily loss | Implemented; off by default |
| Limits on the number of orders per second, and a manual stop switch | Pending |
| Venue-specific margin schedules, financing/settlement and forced liquidation policies | Pending |
| Live feed ordering, per-strategy queues, recorder and conversion to Parquet | Implemented; tested with made-up data only |
| Exchange connections and broker-report adapters | Pending |
| Standalone app with control panel, charts and independent workspaces | Implemented |
| Equity, cash and holdings at any candle of a run, saved to Parquet | Implemented in the app |
| Strategy language and optimization framework | Pending |
