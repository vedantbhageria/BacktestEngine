# Backtest Engine app

One Rust program loads the data, runs strategies, keeps their results and
serves the dashboard on this computer. The desktop app starts that program and
shows the dashboard in a window. [backtest.toml](../backtest.toml) controls both.

```mermaid
flowchart LR
    File["backtest.toml"] --> Panel["Control panel<br/>control_panel.rs"]
    UI["Dashboard<br/>web/"] <-->|local HTTP| Server["server.rs"]
    Server --> Runs["Run manager<br/>run_manager.rs"]
    Panel --> Runs
    Runs --> Data["Data manager<br/>data_manager.rs, candles.rs"]
    Runs --> Strategies["Strategy manager<br/>strategy_manager.rs"]
    Strategies --> Replay["Replay<br/>replay.rs"]
    Sandbox["Sandbox builder<br/>sandbox_builder.rs"] --> Replay
    Replay --> Recorder["Recorder<br/>recorder.rs"]
    Recorder --> Results["Result store<br/>results.rs"]
    Results --> Pages["Chart pages<br/>chart_pages.rs"]
    Pages --> Server
```

## Run it

From the repository root:

```sh
cargo run --release --manifest-path charting/Cargo.toml -- backtest.toml
```

Open the address it prints. For the desktop window, see
[desktop/README.md](desktop/README.md).

Change a setting in `backtest.toml` and restart, or override one for a single
start with `--set`:

```sh
cargo run --release --manifest-path charting/Cargo.toml -- backtest.toml --set sandbox.execution.spread_percent=0.2
```

While editing the dashboard, use `--set app.web_folder=charting/web` and reload
the page to see each change. Otherwise the dashboard built into the program is
used.

## Where to look

| To change or debug | Open |
|---|---|
| Any setting, its default or its allowed values | `backtest.toml`, `src/control_panel.rs` |
| How settings become the engine's sandbox | `src/sandbox_builder.rs` |
| Which instruments exist, and reading Parquet files | `src/data_manager.rs`, `src/candles.rs` |
| Trading rules | `src/ema_crossover.rs` |
| The list of strategies | `src/strategy_manager.rs` |
| Threads and the event queue of a run | `src/replay.rs` |
| What a run records for its charts | `src/recorder.rs` |
| The order of steps in a run, and its log lines | `src/run_manager.rs` |
| Memory limit and expiry of results | `src/results.rs` |
| Data sent to a chart | `src/chart_pages.rs` |
| HTTP addresses | `src/server.rs` |
| Order matching, portfolio and margin | the core library in `../src` |

To add a strategy, write its file next to `ema_crossover.rs`, name it in
`StrategyName`, and add it to both matches in `strategy_manager.rs`.

## Follow a run in the log

Each line names the run and the stage that wrote it. The plan line holds every
setting the run used, including its defaults.

```text
run 1 | plan | {"symbol":"BTCUSDT", ... "spread_percent":0.1, ...}
run 1 | data | 1 instruments, 131040 bars, 0.6 ms
run 1 | replay | 2358 signals, 2348 orders, 0 rejected, 2348 fills, final equity 85074.11, 60.4 ms
run 1 | results | 1 stored, 3.3 of 1024 MiB used, 0 evicted
run 2 | failed at data | Unknown instrument
```

The dashboard shows the same stage beside an error. The stages are settings,
data, sandbox, strategy, replay, results and charts.

## Strategy runs

The default strategy buys 0.05 units after EMA 20 crosses above EMA 50 and
sells when it crosses below. It starts with 100,000 USDT. Orders fill at the
next candle's open with a 0.1% spread, 0.05% slippage, 0.1% commission and up
to 10% of the candle's volume. All instruments in a run share one portfolio.

From and Through select whole UTC days by candle opening time. A blank field
uses all available history on that side. Indicators, orders and accounting
start fresh at the first selected candle.

**Summary only** returns final totals and positions. It runs the same strategy
but keeps no chart history, so it uses none of the chart memory.

Run time covers loading, the strategy and collecting results. It excludes
drawing and chart requests.

### Order storage

`engine.order_storage` chooses how orders are kept. Results are identical.

| Setting | Active orders | Finished orders |
|---|---|---|
| `full` | In memory | In memory |
| `compact` | Hash map | Written to a temporary file |
| `background` | Hash map | Written by a background thread |
| `slots` | Generational slots with overflow | Written by a background thread |

The last three need about 104 bytes per order in `engine.scratch_folder`. See
[storage behavior and benchmarks](../docs/order-retention.md).

### Chart memory

Runs with full charts share `engine.chart_result_mb`, 1,024 MiB by default. A
13,104,000-candle run uses about 228 MiB.

Memory is reserved before a run starts. When space is short, the oldest result
that nobody is reading is removed, and its charts ask for a new run. If other
runs or readers hold the space, a run waits up to
`engine.result_wait_seconds`, then fails with an explanation. A run larger than
the whole limit is refused at once. The limit excludes replay working memory
and order history.

## Dashboard

| File | Role |
|---|---|
| `web/app.js` | Tabs, watchlist, keys and engine status |
| `web/workspace.js` | Controls and results of one strategy or chart |
| `web/chart.js` | View, layers, crosshair and equity curve |
| `web/renderer.js` | Candles and volume with WebGL 2, or a 2D canvas without it |
| `web/candles.js` | Loaded pages, merged candles and the cache of recent charts |
| `web/engine.js` | Requests, timeouts and reconnecting |

A chart loads 1,024-candle pages around the view and keeps recently used
charts in memory. When candles would be narrower than a pixel, neighbors are
merged into longer candles, so a frame costs the same for a day or for the
whole history. The line under the chart says how long the drawn candles are.
Signals and fills appear while there is room to tell them apart.

| Key | Action |
|---|---|
| Up, Down | Previous or next instrument |
| Left, Right, Page Up, Page Down | Move the chart |
| +, − | Zoom |
| Home, End | Whole range, latest candles |
| / | Search instruments |

Dragging moves the chart, the wheel zooms at the pointer, and Shift with the
wheel moves sideways. Double-click returns to the latest candles.

If the engine stops, open charts stay usable and the page reconnects when it
returns. Results live in the engine's memory, so rerun a strategy to load
charts that were not open before the restart.

## HTTP addresses

| Address | Result |
|---|---|
| `GET /api/symbols` | Instrument names |
| `GET /api/settings` | The loaded control panel |
| `POST /api/backtest` | Totals, positions, sandbox settings and a run ID |
| `GET /api/chart` | An Arrow IPC file with candles, averages, signals and equity |

Backtests accept `symbol` (or `ALL`), `fast`, `slow`, `lots`, `start_date`,
`end_date` (`YYYY-MM-DD`) and `summary_only`. Missing values come from
`backtest.toml`. They need the header `X-Backtest-Request: run`, so other
websites cannot start them. Charts accept `run_id`, `symbol`, and either `days`
or `offset` and `rows`. Adding `days` to a page request also returns the equity
curve and recent fills of that range. Errors return
`{"error": "...", "stage": "..."}`.

The app listens on this computer only. It has no login, so keep it that way.

## Tests and benchmarks

```sh
cargo test --release --manifest-path charting/Cargo.toml
node charting/benchmarks/dashboard.mjs current http://127.0.0.1:18765/
node charting/benchmarks/dashboard-check.mjs http://127.0.0.1:18765/
node charting/desktop/check.mjs
```

`dashboard.mjs` measures opening, switching, panning and zooming in headless
Chrome. `dashboard-check.mjs` compares every loaded candle, signal and fill with
the engine's data, and checks switching, zoom limits and graphics recovery.
`check.mjs` opens the packaged desktop app, stops its engine and checks
that the window recovers.

`standalone.py` and `dashboard.mjs` compared this version with commit 551e1b0,
the last one with the Go gateway. All 51 results and chart responses matched.

| Median on the same Windows computer | With gateway | Now |
|---|---:|---:|
| Full run, 13,104,000 candles, 8 alternating pairs | 3,342 ms | 3,306 ms |
| Load one chart page | 1.90 ms | 1.52 ms |
| Switch to a new instrument | 31.7 ms | 30.4 ms |
| Switch back to a recent instrument | 31.8 ms | 13.9 ms |
| Drag 20,000 candles, slowest 5% of frames | 66.7 ms | 16.8 ms |
| Drag 120,000 candles, slowest 5% of frames | 283.5 ms | 16.7 ms |
| Dashboard JavaScript memory | 30.5 MiB | 3.6 MiB |

The four full-run pairs saved in `standalone-windows.json` were noisier: 3,727
ms with the gateway and 3,964 ms now. The eight pairs above, and six more in
fresh processes (3,329 and 3,313 ms), did not repeat that gap.

`benchmarks/renderer-data.mjs` and `renderer-run.mjs` compare candle renderers.
Results named `bte1`, `multiplex`, `transfer` and `dashboard-render` were
measured on the gateway version. Their scripts are in commit 551e1b0.

`web/arrow.js` is Apache Arrow 21.1.0. Its license and notice are
beside it.
