# Architecture reference for agents

Written for AI agents, not people. It says how the parts fit, in which order things happen, which rules must hold and which file to open. When this text and the code disagree, the code is right: fix the text in the same change.

## Contents

| File | Read it before you touch |
|---|---|
| `README.md` (this file) | anything: system map, file index, change guide, rules |
| [core.md](core.md) | events, queue, market state, strategies, indicators, history |
| [orders-and-accounts.md](orders-and-accounts.md) | orders, fills, cash, margin, risk limits, order storage |
| [data-and-live.md](data-and-live.md) | Parquet files, tick replay, live feed, recorder, log conversion |
| [app.md](app.md) | settings, runs, HTTP routes, saved runs, dashboard, desktop window |
| [tests-and-history.md](tests-and-history.md) | tests, benchmarks, performance rules, missing features, removed designs |

## Keeping it current

A change is an architecture change if it adds, removes or renames a crate, module, public type, thread, queue, file format, setting, HTTP route, error stage or test suite, or if it changes the order of events, who owns some data, a formula, a default or a rule listed here.

1. Edit these files in the same change as the code.
2. Run `node docs/architecture/check.mjs`. It checks links, file paths and code names, and lists source files that changed after the last commit to this folder. Read that list and update what they affect.
3. If you changed a diagram, also run it with the Mermaid parser: `node docs/architecture/check.mjs --mermaid FOLDER`, where `FOLDER` has `mermaid` and `jsdom` installed with npm. Install them outside the repository.
4. Copy the changed sections to the Notion copy. `AGENTS.md` (local, not in git) has its link. These files are the source; Notion is the copy.

## What the system is

A single-machine backtest engine in Rust with a local charting app. It replaces AmiBroker for the owner. It replays candles or trades through one strategy, simulates fills, cash, margin and risk limits, and shows the result. A separate crate receives live events, feeds the same engine and records them to Parquet. **No order ever reaches a real exchange**: there is no exchange adapter of any kind, for data or for orders.

```mermaid
flowchart TB
  user([Person])
  subgraph desktop["charting/desktop (Electron)"]
    main["main.cjs: window"]
    backend["backend.cjs: LocalEngine supervisor"]
  end
  subgraph page["charting/web (browser page)"]
    js["app.js, workspace.js, chart.js"]
  end
  subgraph server["charting: backtest_chart_server process"]
    http["http.rs and server.rs"]
    runs["run_manager.rs"]
    replay["replay.rs"]
  end
  core["backtest_engine core (src/)"]
  md["market_data"]
  tr["tick_replay"]
  live["live_data"]
  adapter["Exchange adapter: does not exist yet"]
  candles[("data/crypto candles_1m")]
  ticks[("MARKET/ticks")]
  saved[("data/runs")]
  logs[("live logs and converted Parquet")]
  toml["backtest.toml"]

  user --> main
  user --> js
  main --> backend
  backend -- "spawns, waits for the ready line" --> server
  main -- "loads the page" --> js
  js -- "HTTP on 127.0.0.1: JSON and Arrow IPC" --> http
  http --> runs --> replay --> core
  toml --> server
  runs --> md
  replay --> md
  md --> candles
  md --> ticks
  runs --> saved
  tr --> md
  tr --> core
  adapter -. "LiveEvent" .-> live
  live --> core
  live --> md
  live --> logs
```

## Crates

There is no Cargo workspace. Every crate has its own `Cargo.toml`, `Cargo.lock` and `target/`; build each with `--manifest-path`. All use edition 2024 and the default release profile.

```mermaid
flowchart LR
  core["backtest_engine<br/>root Cargo.toml, src/<br/>no dependencies"]
  md["market_data<br/>arrow, parquet 60.2.0"]
  tr["tick_replay"]
  lv["live_data"]
  ch["charting<br/>package backtest_chart_server"]
  pb["benchmarks/parquet_page_benchmark"]
  sb["benchmarks/scheduler_benchmark"]
  md --> core
  tr --> core
  tr --> md
  lv --> core
  lv --> md
  lv -. "tests" .-> tr
  ch --> core
  ch --> md
  ch -. "tests" .-> lv
  pb --> core
  pb --> md
  sb --> core
```

Arrows mean "depends on". The core must stay free of dependencies, files other than the order scratch file, and network code. Only `market_data` knows the Parquet layout of market data.

## Which path uses what

| Path | Reads | Indicators run on | Queue | Strategy runs on | Started by |
|---|---|---|---|---|---|
| Candle backtest (the app) | `market_data::candles` | producer thread | block queue | thread that handles the HTTP request | `charting/src/replay.rs` |
| Tick replay | `market_data::ticks` through `Ticks` | calling thread that fills blocks | block queue | consumer, chosen by the caller | `tick_replay/src/lib.rs`; library only, not in the app |
| Live | `Inbox` of a `Hub` | the strategy's own thread | one event queue per receiver | the strategy's own thread | `StrategyRunner` in `live_data/src/runner.rs`; library only |

All three end in the same call: `CentralEventEngine::process_with_simulator`.

## File index

### Core, `src/`

| File | Holds |
|---|---|
| `src/lib.rs` | public modules; compiles the code in `docs/custom-indicators.md` as a test |
| `src/market.rs` | `InstrumentId`, `MarketRegistry`, `MarketState` and its columns |
| `src/history.rs` | `RingBuffer`, `Bar`, `HistoryColumns`, `BarHistory` |
| `src/look_back.rs` | past bars and indicator rows for the strategy side |
| `src/indicators.rs` | single indicators and window functions |
| `src/rolling.rs` | incremental window kernels and `SharedRollingWindow` |
| `src/indicator_plan.rs` | `IndicatorSpec`, `IndicatorPlan`, `InstrumentIndicators` |
| `src/derived.rs` | indicators on indicators, maths, comparisons, `CustomIndicator` |
| `src/spsc.rs` | bounded single-producer single-consumer queue |
| `src/event_engine.rs` | producer, batches, blocks, `Strategy`, `CentralEventEngine` |
| `src/order.rs` | order records, reports, state machine, `OrderActions` |
| `src/order_archive.rs` | order records in a scratch file; submodule of `order` |
| `src/active_slots.rs` | 256 reusable slots for live orders |
| `src/execution.rs` | `ExecutionSimulator`: when, at what price and how much fills |
| `src/portfolio.rs` | cash, positions, reservations |
| `src/margin.rs` | `Money`, margin models, checked arithmetic |
| `src/risk.rs` | order value, position value and daily loss limits |
| `src/sandbox.rs` | `SandboxSettings`: builds engine, simulator and queue together |

### Other crates

| File | Holds |
|---|---|
| `market_data/src/lib.rs` | `SCALE`, `Kind`: folder layout and file names |
| `market_data/src/candles.rs` | write, open, stream and page one-minute candles |
| `market_data/src/ticks.rs` | write and read trades |
| `market_data/src/table.rs` | the only Parquet writer for market data |
| `market_data/src/bin/import_candles.rs` | converts the former one-file-per-instrument layout |
| `tick_replay/src/lib.rs` | `Ticks` merge and `publish` |
| `live_data/src/event.rs` | `LiveEvent` and its 80-byte record |
| `live_data/src/feed.rs` | puts mixed-up events in order |
| `live_data/src/hub.rs` | numbers events and hands them to every receiver |
| `live_data/src/runner.rs` | runs one strategy live |
| `live_data/src/recorder.rs` | event logs on disk |
| `live_data/src/convert.rs` | logs to Parquet |
| `live_data/src/bin/convert_logs.rs` | the same by hand |
| `charting/src/*.rs` | see the module diagram in [app.md](app.md) |
| `charting/web/*.js` | see the page modules in [app.md](app.md) |
| `charting/desktop/*` | see the desktop section in [app.md](app.md) |

## Change guide

| To do this | Change | Then check |
|---|---|---|
| Add a built-in indicator | `IndicatorSpec` and its methods in `src/indicator_plan.rs`; kernel in `src/indicators.rs` or `src/rolling.rs`; `Series` in `src/derived.rs` if it may read another indicator | plan tests, fused windows, `docs/custom-indicators.md` |
| Add an indicator without touching the engine | implement `CustomIndicator` and `CustomState` | `docs/custom-indicators.md` |
| Add a strategy to the app | new file in `charting/src/` with `check`, `indicators` and a `Recorded` type; `StrategyName` in `charting/src/control_panel.rs`; both matches in `charting/src/strategy_manager.rs`; `mod` line in `charting/src/main.rs` | recorder and chart columns are shaped for two EMAs, see [app.md](app.md) |
| Add a setting | the struct and its `Default` in `charting/src/control_panel.rs`; `backtest.toml`; mapping in `charting/src/sandbox_builder.rs` | a test requires `backtest.toml` to list every setting at its default |
| Change how orders fill | `src/execution.rs` | [orders-and-accounts.md](orders-and-accounts.md); keep both `#[inline(always)]`; `run_test.rs` |
| Add a margin model | `MarginModel` in `src/margin.rs` | `preview` and `commit` stay separate |
| Add a risk limit | `RiskLimits`, `RiskStops`, `check` in `src/risk.rs`; `RejectionReason` in `src/order.rs`; its byte code in `src/order_archive.rs`; `RiskDials` | orders that reduce a position must still pass |
| Add a field to `OrderRecord` | `src/order.rs` and the 104-byte layout in `src/order_archive.rs` | archive round-trip tests |
| Change a Parquet column | `market_data` writer and reader, `market_data/README.md` | live conversion, saved candles, import tool |
| Change `LiveEvent` | encode, decode and checksum in `live_data/src/event.rs`; new log magic if old logs cannot be read | cut-log and conversion tests |
| Connect an exchange | a new crate that sends `LiveEvent` into the channel read by `Feed::run` | gaps must be sent as `LiveEvent::gap` |
| Add an HTTP route | `charting/src/server.rs`, both the route and the list that answers 405 | `charting/web/engine.js` is the only page file that calls the engine |
| Add a page file | `WEB` in `charting/src/server.rs` and its length | the policy allows scripts from this server only |

## Rules that must hold

1. **One owner.** Everything the strategy, orders, portfolio and simulator use belongs to the one thread that calls the engine. No locks in the event path.
2. **Check first, then change.** A rejected batch, report, order or book leaves all state as it was. The order is always check, preview, store, commit, callback.
3. **Time never goes back.** The engine clock accepts equal times and refuses earlier ones.
4. **No look-ahead.** A strategy never sees a batch the simulator has not finished. The producer runs ahead, so past values come from `LookBack`, never from the producer. Orders from a snapshot wait for a later event, except with `CandleModel::SameClose`.
5. **Bar time is the close.** `Bar::timestamp_ns` is the end of the candle. Files, saved runs and chart pages use the opening time.
6. **One gate for orders.** `CentralEventEngine::next_order_command` is the only way from a strategy to an execution provider: risk limits, then cash and margin.
7. **One way in for reports.** Simulated and real reports both go through `CentralEventEngine::process_order_report`.
8. **Money is whole numbers.** `Money` is `i128`, prices are ticks, quantities are lots, rates are basis points. Fees and margin round up. Overflow is an error.
9. **Every indicator value is written on every update.** Output buffers are reused, so a skipped one would show an old value of another event.
10. **Instrument slots are positions.** `InstrumentId` is market and slot; the slot indexes every column.
11. **Order numbers start at 1 and are never reused** in one engine.
12. **Settings for speed or storage never change a result.** Queue sizes, waiting, order storage and summary-only give equal totals. `run_test.rs` checks it.
13. **Published data is never overwritten.** Market files are created with create-new; conversions write to `.partial` and rename.
14. **The app is reachable from this machine only.** `app.listen` must be a loopback address.

## Units

| Quantity | Type | Unit |
|---|---|---|
| Engine time | `i64` | nanoseconds since 1970, UTC |
| Candle files, saved runs, chart pages | `i64` | milliseconds, opening time |
| Tick files | `i64` | microseconds |
| Prices and quantities in files and `LiveEvent` | `i64`, `u64` | times `SCALE`, 100,000,000 |
| Order prices | `i64` ticks | `price_tick` of the instrument |
| Order quantities | `u64` lots | `quantity_lot` of the instrument |
| Money | `i128` | in the app, one unit is one tick times one lot, so `1 / (price_tick * quantity_lot)` units per currency unit |
| Rates | `u32` | basis points, 0.01 % |

## Words

| Word | Meaning here |
|---|---|
| batch | all events of one timestamp, `SnapshotBatch` |
| block | many batches in one queue slot, `SnapshotBlock` |
| snapshot | what the strategy sees for one batch, `SnapshotView` |
| slot | position of an instrument in its market; also a reusable place for a live order |
| plan | compiled list of indicators (`IndicatorPlan`), or one complete run (`RunPlan`) |
| mark | latest price used to value a position |
| moment | live: events of one time and kind; app: the account after one candle (`Moment`) |
| summary only | a run that returns totals and keeps no chart data |
