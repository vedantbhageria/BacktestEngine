# Orders, fills, cash, margin and risk

Files: `src/order.rs`, `src/order_archive.rs`, `src/active_slots.rs`, `src/execution.rs`, `src/portfolio.rs`, `src/margin.rs`, `src/risk.rs`, `src/sandbox.rs`. When each step happens inside a batch: [core.md](core.md).

## Path of one order

```mermaid
flowchart TB
  s["Strategy: OrderActions::submit"] --> v{"known instrument, quantity above 0?"}
  v -- no --> e["OrderError to the strategy, no order made"]
  v -- yes --> p["OrderRecord Pending, OrderCommand::Submit queued"]
  p --> g["next_order_command"]
  g --> r{"RiskEngine::check"}
  r -- "limit broken" --> rej["report Rejected"]
  r -- ok --> c{"PortfolioEngine::reserve_with_quote"}
  c -- "not enough" --> rej
  c -- "cash, fees and margin set aside" --> t{"simulator tick equals portfolio tick?"}
  t -- no --> rej
  t -- yes --> h["ExecutionSimulator::handle_command"]
  h -- "limit price not above 0, or time overflow" --> rej
  h --> a["report Accepted; WorkingOrder waits, eligible after latency"]
  a --> m["market event"]
  m --> f{"price and volume allow a fill?"}
  f -- no --> m
  f -- yes --> q{"affordable_fill"}
  q -- "all or part" --> fill["report Fill"]
  q -- "none, or remainder cancelled" --> cc["report CancelledForCash"]
  fill --> rest{"lots left?"}
  rest -- yes --> m
  rest -- no --> done["Filled"]
  rej --> pr["process_order_report"]
  a -.-> pr
  fill -.-> pr
  cc -.-> pr
  pr --> pv["preview, archive, portfolio, commit, clock"] --> cb["Strategy::on_order_update"]
```

Without a portfolio the engine has no risk engine either, and every order passes the gate.

## Order states

```mermaid
stateDiagram-v2
  [*] --> Pending : submit
  Pending --> Accepted : Accepted
  Pending --> Rejected : Rejected(reason)
  Pending --> PartiallyFilled : Fill, part
  Pending --> Filled : Fill, all
  Accepted --> PartiallyFilled : Fill, part
  Accepted --> Filled : Fill, all
  PartiallyFilled --> PartiallyFilled : Fill, part
  PartiallyFilled --> Filled : Fill, rest
  Pending --> Cancelled : Cancelled or CancelledForCash
  Accepted --> Cancelled : Cancelled or CancelledForCash
  PartiallyFilled --> Cancelled : Cancelled or CancelledForCash
  Pending --> Expired : Expired
  Accepted --> Expired : Expired
  PartiallyFilled --> Expired : Expired
  Filled --> [*]
  Cancelled --> [*]
  Rejected --> [*]
  Expired --> [*]
```

- `cancel_pending` is a flag, not a state. `CancelRejected` clears it and needs it to be set. A second cancel returns `Ok(false)`.
- `CancelledForCash` ends as `Cancelled` with reason `InsufficientCash`.
- Only `OrderStatus::Rejected` counts as rejected in `OrderEngine::counts`.
- The simulator never sends `Expired` or `CancelRejected`; they exist for a real venue.

### Report rules

`ExecutionReport { order_id, sequence, timestamp_ns, kind }`. `OrderEngine::preview_at` checks in this order:

| Condition | Result |
|---|---|
| unknown order | `UnknownOrder` |
| sequence below the last | `StaleReport` |
| same sequence, identical report | `Ok(None)`: nothing changes |
| same sequence, different report | `ConflictingReport` |
| sequence skips a number | `SequenceGap` |
| earlier than the order's last update or the engine clock | `OutOfOrder` |
| order already finished | `InvalidTransition` |
| fill of 0 or more than remains | `InvalidFillQuantity` |

The first report of an order has sequence 1.

```mermaid
sequenceDiagram
  participant V as Simulator or real venue
  participant E as CentralEventEngine
  participant O as OrderEngine
  participant A as Archive
  participant P as PortfolioEngine
  participant S as Strategy
  V->>E: process_order_report(report)
  E->>O: preview_at: next record, nothing changed yet
  E->>A: stage_update, only finished orders in slots mode
  E->>P: apply_update: own preview, then commit
  E->>O: commit_update
  E->>E: clock = report time
  E->>S: on_order_update
```

## Order gate

`CentralEventEngine::next_order_command` turns errors into rejections:

| Source | `RejectionReason` |
|---|---|
| daily loss reached | `DailyLossLimit` |
| order too large | `OrderValueLimit` |
| position would be too large | `PositionValueLimit` |
| `InsufficientMargin` | `InsufficientMargin` |
| `InsufficientCash` | `InsufficientCash` |
| `InsufficientPosition`, `MissingMark` | `Risk` |
| `InvalidQuantity`, `InvalidPrice`, `ArithmeticOverflow` | `Invalid` |
| any other `PortfolioError` | not a rejection: the run stops |

`Venue` and `Other` are for real venues. A cancel for a finished order is dropped here.

## Execution simulator

State per instrument (`InstrumentExecution`): waiting orders in submission order, volume of the last candle, lots of it already used (`budget_used`), latest quote, both book sides.

### Settings

| `ExecutionConfig` field | Choices | Library default | App default |
|---|---|---|---|
| `liquidity` | `VolumeParticipation { percent, missing_trade_lots }`, `FixedLots`, `TopOfBook`, `Depth` | 10 % | 10 % |
| `spread` | `FixedPercent`, `ObservedOrFixedPercent`; full width | 0.1 % | 0.1 % |
| `slippage` | `FixedPercent`, `None` | 0.05 % | 0.05 % |
| `candle` | `CompletedVolume`, `PreviousVolumeAtOpen`, `SameClose` | `CompletedVolume` | `PreviousVolumeAtOpen` |
| `resting_limit` | `Touch`, `TradeThrough`, `QueueAhead { lots }` | `TradeThrough` | `TradeThrough` |
| `resting_trade_participation_percent` | share of a trade for resting limits when a book is used | 10 % | 10 % |
| `market_time_in_force` | `GoodTillCancelled`, `ImmediateOrCancel` | `GoodTillCancelled` | `ImmediateOrCancel` |
| `latency_ns` | time until an order can fill | 5 ms | 0 |
| `units` | `price_tick`, `quantity_lot`; per instrument with `set_units` | 0.01, 0.001 | 0.00000001, 0.001 |

`ExecutionConditions::default` in `src/sandbox.rs` is the library default with `PreviousVolumeAtOpen`.

### When a market order fills

```mermaid
flowchart TB
  o["order sent after candle N closes"] --> m{"CandleModel"}
  m -- "PreviousVolumeAtOpen (next_open)" --> a["opening price of N+1<br/>volume share of N"]
  m -- "CompletedVolume (next_close)" --> b["close of N+1<br/>volume share of N+1"]
  m -- "SameClose (same_close)" --> c["close of N, at once<br/>volume share of N<br/>latency must be 0"]
  a --> r{"all filled?"}
  b --> r
  c --> r
  r -- yes --> d["Filled"]
  r -- no --> t{"MarketTimeInForce"}
  t -- ImmediateOrCancel --> x["Cancelled"]
  t -- GoodTillCancelled --> w["waits for the next event of the same kind"]
```

An order takes part in a candle only if `eligible_ns` (submit time plus latency) is not after the candle's start. For trades and books it is compared with the event time.

### Price and quantity

1. **Taking price**: reference price (open, close or trade price) moved by half the spread against the order, or the observed ask or bid with `ObservedOrFixedPercent`. Then slippage against the order. Then rounded to a tick against the order.
2. A limit order takes if that price is within its limit. Otherwise it may fill **resting** at its own limit price, if the range allows it: `TradeThrough` needs the price to go beyond the limit, `Touch` and `QueueAhead` need it to reach the limit. Resting fills have no spread or slippage.
3. A trade whose aggressor is on the order's side cannot fill a resting order.
4. **Quantity**: the smaller of what remains and the shared budget. Budget is `floor(volume lots * percent / 100)`, or the fixed number. All orders of one instrument share it, oldest first. The opening and the candle share one budget.
5. `QueueAhead` first takes the lots ahead out of the budget.
6. Without any known volume, such as at the first opening of an instrument, nothing fills and nothing is cancelled. A known volume whose share is 0 lots does cancel `ImmediateOrCancel` market orders.
7. The `Execute` callback asks the portfolio; the answer, `CashDecision`, may reduce the lots or cancel the rest.

With `TopOfBook` or `Depth`, orders walk the opposite levels, with slippage per level. Repeated snapshots keep the quantity already taken; only an increase of the displayed quantity adds more. Trades then fill resting limits only.

`#[inline(always)]` on `ExecutionSimulator::candle` and `matching` is deliberate: without it a run over 100 instruments takes about 10 % longer.

## Portfolio

`PortfolioConfig` has `accounts`, `models`, `groups` and one `InstrumentRisk` per instrument. An account is `Cross` or `Isolated`; isolated accounts hold exactly one instrument.

```mermaid
classDiagram
  class PortfolioEngine {
    markets positions and pending prices
    accounts Vec AccountBalance
    margin MarginEngine
    reservations Full or Slots
    cash_checks CashCheckConfig
    mark() reserve() position() account()
  }
  class AccountBalance {
    cash
    spot_value
    derivative_unrealized
    realized_pnl
    fees
    used_initial
    used_maintenance
    reserved_margin
    reserved_cash
    reserved_fees
  }
  class Position {
    quantity_lots
    entry_cost
    mark_ticks
    realized_pnl
    unrealized_pnl
    fees
    spot_value
    reserved_margin
    reserved_cash
    reserved_fees
    pending_buy_lots
    pending_sell_lots
  }
  class InstrumentRisk {
    account
    model
    price_tick
    tick_lot_value
    fee_bps
    market_order_buffer_bps
  }
  class Reservation {
    side
    remaining
    risk_price
    cash_per_lot
    fee_per_lot
  }
  PortfolioEngine *-- AccountBalance
  PortfolioEngine *-- Position
  PortfolioEngine *-- Reservation
  PortfolioEngine --> InstrumentRisk
```

| Formula | |
|---|---|
| `collateral_equity` | `cash + derivative_unrealized` |
| `equity` | `collateral_equity + spot_value` |
| `available_cash` | `cash - reserved_cash - reserved_fees` |
| `available_margin` | `available_cash + derivative_unrealized - used_initial - reserved_margin` |
| `maintenance_breach` | `collateral_equity < used_maintenance`; only reported, nothing is liquidated |

### Reserving

- **Reference price** is the latest mark. A spot market buy uses the ask with `MarketBuyReference::AskOrMark`, if a quote exists and is not older than `max_quote_age_ns`.
- A market order adds `market_order_buffer_bps`. A spot limit buy reserves exactly its limit price. Other limits reserve the higher of limit and buffered reference.
- Spot buys set aside price and fee. Spot sells set aside the inventory and no cash: selling more than held, counting other open sells, is `InsufficientPosition`.
- Other models set aside fee and the extra margin of the worst case, as if all open buys or all open sells filled.
- An order that only reduces a position passes even when `available_margin` is negative.
- An instrument without a price yet gives `MissingMark`.

### Filling

`affordable_fill` runs before every simulated fill and matters for spot buys only. If the real cost is above what was reserved plus free cash:

| `CashShortfallPolicy` | App setting | Effect |
|---|---|---|
| `CancelRemainder` | `cash_shortfall = "cancel"` | fills the largest affordable part, cancels the rest |
| `RetainRemainder` | `cash_shortfall = "keep"` | fills what does not touch other orders' reservations, keeps the rest waiting |

`mark`, `reserve_with_quote` and `apply_update` all build a complete `Change` with `preview` and then `commit` it. Closing part of a position takes its share of `entry_cost`; the last lot takes the exact rest.

## Margin models

| `MarginModel` | Initial and maintenance requirement |
|---|---|
| `CashSpot` | none; the full price is paid in cash |
| `Fixed` | a share of the notional value |
| `Tiered` | each bracket of the notional value at its own rate |
| `Portfolio` | largest loss over up to `MAX_RISK_SCENARIOS` (32) price shocks of a `PortfolioMarginGroup`, at least a floor |

Rules checked at start: initial is never below maintenance, brackets rise, the last bracket has no upper bound. The app offers `CashSpot` and `Fixed` only.

## Risk limits

`RiskLimits` per account, in money units. If every limit is off there is no `RiskEngine` and no cost.

```mermaid
stateDiagram-v2
  [*] --> Trading
  Trading --> Stopped : equity at or below the floor
  Stopped --> Trading : first event of the next UTC day, new floor
  note right of Stopped
    Orders that reduce a position still pass.
    Open orders are not cancelled.
  end note
```

- Floor = equity at the first event of the day minus `max_daily_loss_bps` of it, rounded up. It is taken before that event's prices are applied.
- Midnight belongs to the day that ends, because a candle that closes at midnight covers it.
- `check` first computes the position after this order and all open orders on its side. If that is zero or opposite, the order only reduces and passes.
- Order value uses the limit price, or the latest price for market orders; a sell limit below the market uses the market price.
- Position value uses the higher of that price and the latest price.
- Limits are checked in this order: daily loss, order value, position value. `RiskStops` counts each.

## Order storage

| Mode | Setting | Records in memory | Lookup of finished orders |
|---|---|---|---|
| Full | `order_storage = "full"` | all, by number | direct |
| Slots | `order_storage = "slots"` | active orders and the last finished one | read from the scratch file |

```mermaid
flowchart LR
  o["OrderEngine<br/>dense Vec of active orders"] --> i["ActiveSlots: 256 slots<br/>index mod 256 plus generation,<br/>HashMap when a slot is taken"]
  o -- "finished: stage, then swap_remove" --> b["3 buffers of 1024 records"]
  b -- "Work::Write" --> t["order-archive thread"]
  t --> f[("scratch file<br/>104 bytes at (id - 1) * 104")]
  o -- "Work::Read, Work::Flush" --> t
```

- `enable_slot_orders` must be called before the first order. `PortfolioEngine` then keeps its reservations in slots too.
- Errors of the thread stay and are returned by the next call. Call `flush_order_archive` before accepting a result; `replay.rs` does.
- The file is removed when the archive is dropped. A killed process can leave `orders-*.bin` in the scratch folder.
- In slots mode `orders()` has no fixed order, and a cancel of a finished order is `InvalidTransition`.

Record layout: number, market, slot, quantity, limit price, filled lots, filled notional (16 bytes), created, updated, sequence, last fill lots and price, then at 96 the kind (0 fill, 1 cancelled, 2 cancelled for cash, 3 expired, 4 and up the rejection reason in the order of the `RejectionReason` enum), at 97 the side, at 98 limit or market. Changing the order of `RejectionReason` changes this format; it is a scratch file, so old files do not matter, but `encode` and `decode` must agree.

Background: [order-retention.md](../order-retention.md), [active-slots.md](../active-slots.md).

## Building it all

`SandboxSettings` holds `execution_conditions`, `portfolio_and_margin`, `risk_limits` (one per account, or empty) and `communication`. `create_engine` returns the engine and the simulator; `event_channel` returns the block queue. The app fills it in `charting/src/sandbox_builder.rs`.
