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
    Runs --> Data["Data manager<br/>data_manager.rs"]
    Runs --> Strategies["Strategy manager<br/>strategy_manager.rs"]
    Strategies --> Replay["Replay<br/>replay.rs"]
    Sandbox["Sandbox builder<br/>sandbox_builder.rs"] --> Replay
    Replay --> Recorder["Recorder<br/>recorder.rs, account_history.rs"]
    Recorder --> Results["Result store<br/>results.rs"]
    Recorder --> Saved["Saved runs on disk<br/>saved_runs.rs"]
    Results --> Pages["Chart pages<br/>chart_pages.rs"]
    Pages --> Server
    Results -->|"account at a candle"| Server
    Saved -->|"the same, when the run has left memory"| Server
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
| Which instruments exist | `src/data_manager.rs` |
| Data files: folders, formats, reading and writing | [`../market_data`](../market_data/README.md) |
| Trading rules | `src/ema_crossover.rs` |
| The list of strategies | `src/strategy_manager.rs` |
| Threads and the event queue of a run | `src/replay.rs` |
| What a run records for its charts | `src/recorder.rs` |
| Equity, cash and holdings at any candle | `src/account_history.rs` |
| Files of saved runs | `src/saved_runs.rs` |
| The order of steps in a run, and its log lines | `src/run_manager.rs` |
| Memory limit and expiry of results | `src/results.rs` |
| Data sent to a chart | `src/chart_pages.rs` |
| HTTP addresses | `src/server.rs` |
| Connections from the window, one thread each | `src/http.rs` |
| Order matching, portfolio and margin | the core library in `../src` |

To add a strategy, write its file next to `ema_crossover.rs`, name it in
`StrategyName`, and add it to both matches in `strategy_manager.rs`.
It can use [custom indicators](../docs/custom-indicators.md) built on others.

A strategy can look back at past candles or ticks. It says how far when it
starts, and the engine keeps that much for each instrument:

```rust
fn look_back(&self) -> usize { 50 }

fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
    for event in view.iter() {
        // Five candles ago, with the indicator values from that moment.
        if let Some(past) = view.past(event.instrument, 5) {
            let (close, first_indicator) = (past.bar.close, past.indicators.first());
        }
        // Closing prices, oldest first. The last one is the current candle.
        let closes = view.history(event.instrument).unwrap().close();
    }
}
```

The default is 0, which keeps nothing. `past` returns `None` until enough
candles have been seen. Only data the strategy has already reached is there.
With 100 instruments and 13.1 million candles, a 3.1 s run took 3.9 to 4.0 s
with a look-back of 10 or 50, and 4.3 s with 1,000. Left at 0, it costs nothing
measurable.

## Follow a run in the log

Each line names the run and the stage that wrote it. The plan line holds every
setting the run used, including its defaults.

```text
run 1 | plan | {"symbol":"BTCUSDT", ... "spread_percent":0.1, ...}
run 1 | data | 1 instruments, 131040 bars, 0.6 ms
run 1 | replay | 2358 signals, 2348 orders, 0 rejected (0 by risk limits), 2348 fills, final equity 85074.11, 60.4 ms after waiting 0.0 ms
run 1 | results | 1 stored, 3.3 of 1024 MiB used, 0 evicted
run 2 | failed at data | Unknown instrument
```

The dashboard shows the same stage beside an error. The stages are settings,
queue, data, sandbox, strategy, replay, results and charts.

## Strategy runs

The default strategy buys 0.05 units after EMA 20 crosses above EMA 50 and
sells when it crosses below. It starts with 100,000 USDT. Orders fill at the
next candle's open with a 0.1% spread, 0.05% slippage, 0.1% commission and up
to 10% of a candle's volume. All instruments in a run share one portfolio.

From and Through select whole UTC days by candle opening time. A blank field
uses all available history on that side. Indicators, orders and accounting
start fresh at the first selected candle.

**Summary only** returns final totals and positions. It runs the same strategy
but keeps no history, so it uses none of the chart memory and is not saved.

Run time covers loading, the strategy and collecting results. It excludes
waiting, drawing and chart requests.

The dashboard sends four runs at a time. The others show Waiting and start in
order as earlier ones finish. Closing a waiting workspace cancels its run. The
engine lets 64 runs wait and refuses more with a message.

### When orders fill

A strategy decides when a candle has ended. `sandbox.execution.fill_at` chooses
the price its order fills at:

| Setting | Price | Volume the order can share |
|---|---|---|
| `next_open` | Opening price of the next candle | The candle that just ended |
| `next_close` | Close of the next candle | The next candle |
| `same_close` | Close of the candle that just ended | The candle that just ended |

`same_close` is optimistic, because a real order arrives after that price. It
needs `latency_ms = 0`. Whatever does not fill at once waits for the next
candle. Charts draw each fill on the candle whose price it used.

### Risk limits

`[sandbox.risk]` blocks orders before the cash check. Every limit is off at 0.

| Setting | Blocks an order when |
|---|---|
| `max_order_value` | The order is worth more than this |
| `max_position_value` | The position, with open orders, would be worth more than this |
| `max_daily_loss_percent` | The account has lost this share since the UTC day began |

Orders that only reduce a position always pass. Limits are checked when an
order is sent, so a price move can still take a position past its limit. After
the daily loss, orders that are already waiting can still fill. The results and
the log count the blocked orders.

### Order storage

`engine.order_storage` chooses how orders are kept. Results are identical.

| Setting | Active orders | Finished orders |
|---|---|---|
| `full` | In memory | In memory |
| `slots` | Generational slots with overflow | Written by a background thread |

`slots` needs about 104 bytes per order in `engine.scratch_folder`. The former
names `compact` and `background` now mean `slots`. See
[storage behavior and benchmarks](../docs/order-retention.md).

### The account at an earlier time

Click a candle or the equity curve, or enter a time, to see the equity, the cash
and every holding with its value at the end of that candle. All fills that used
a price of that candle are included. Pointing at a candle or at the curve shows
the equity alone.

During a run, only equity and cash are noted, once per candle. Holdings are
added up from the fills when somebody asks for them, and valued at the closing
price of that candle. In a cash account, cash and holdings add up to the equity.
On margin, the difference between equity and cash is the open profit.

### Saved runs

Every run with full charts is saved in `data.runs_folder`, so its account can
still be looked up after a restart. **Saved runs** at the top of the window lists
them. A run that is still in memory opens with its charts. An older one opens
with its totals, equity curve and account. Its candle charts are not on disk, so
press Run to calculate them again.

A run is a folder named after its instruments, its strategy and a code for
everything in it. The same backtest always gets the same name, so it is saved
once. Running it again only updates its date.

| File | Columns |
|---|---|
| `fills.parquet` | `symbol`, `candle_time`, `time`, `side`, `price`, `quantity`, `order_id` |
| `account.parquet` | `candle_time`, `equity`, `cash`; the settings and totals are in the file's metadata under `run`, as JSON |

Times are UTC. `candle_time` is when a candle opened, and a fill has that of the
candle whose price it used. Other programs can read these files as they are:

```python
fills = pandas.read_parquet("data/runs/BTCUSDT_ema_crossover_.../fills.parquet")
```

Nothing is deleted automatically. The list shows the folder and its size. To
remove a run, delete its folder. An empty `data.runs_folder` turns saving off.
If a run cannot be saved, for example because the disk is full, its results are
still shown, with the reason.

Values of holdings come from the candle files. If such a file changes after the
run, its instrument keeps its quantity but no longer has a value.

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
| `web/account.js` | The account at a picked candle |
| `web/saved.js` | The list of saved runs |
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
wheel moves sideways. Double-click returns to the latest candles. A click
without dragging picks a candle and shows the account at its end.

If the engine stops, open charts stay usable and the page reconnects when it
returns. Chart data lives in the engine's memory, so rerun a strategy to load
charts that were not open before the restart. The account of a saved run is read
from disk.

## HTTP addresses

| Address | Result |
|---|---|
| `GET /api/symbols` | Instrument names |
| `GET /api/settings` | The loaded control panel |
| `POST /api/backtest` | Totals, positions, sandbox settings and a run ID |
| `GET /api/chart` | An Arrow IPC file with candles, averages, signals and equity |
| `GET /api/account` | Equity, cash and holdings at the end of one candle |
| `GET /api/runs` | The saved runs, latest first |
| `GET /api/run` | A saved run's settings and totals, with its equity curve if its charts are no longer in memory |

Backtests accept `symbol` (or `ALL`), `fast`, `slow`, `lots`, `start_date`,
`end_date` (`YYYY-MM-DD`) and `summary_only`. Missing values come from
`backtest.toml`. They need the header `X-Backtest-Request: run`, so other
websites cannot start them. Charts accept `run_id`, `symbol`, and either `days`
or `offset` and `rows`. Adding `days` to a page request also returns the equity
curve and recent fills of that range. `/api/account` takes `run_id` and
`candle`, counted from the start of the run, and `/api/run` takes `run_id`.
Errors return `{"error": "...", "stage": "..."}`.

The app listens on this computer only. It has no login, so keep it that way.

## Tests and benchmarks

```sh
cargo test --release --manifest-path charting/Cargo.toml
node charting/benchmarks/dashboard.mjs current http://127.0.0.1:18765/
node charting/benchmarks/dashboard-check.mjs
node charting/desktop/check.mjs
```

`dashboard.mjs` measures opening, switching, panning and zooming in headless
Chrome. `dashboard-check.mjs` starts the release build itself and restarts it
halfway. It compares every loaded candle, signal and fill with the engine's data,
and checks switching, zoom limits, graphics recovery, looking back at the account
and reopening saved runs.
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

### Compared with NautilusTrader and AmiBroker

`benchmarks/nautilus/compare.py` runs the same moving average crossover, without
charts, in each engine. The candles, 0.1% fee and order size are the same, with no
spread or slippage. Orders fill at the next open. NautilusTrader fills at the close
of the candle that caused the order, which is the same price in this data. Times
are medians in seconds on one Windows laptop, with the lowest and highest in
brackets. Memory is the median peak working set of repeat runs.

| 100 instruments, 13,104,000 candles | First run | Repeat run | Memory |
|---|---:|---:|---:|
| This engine | 4.6 (4.1–5.3) | 3.3 (3.0–4.6) | 144 MiB |
| NautilusTrader, Rust, read in chunks | 61.3 (57.1–66.8) | 55.3 (55.1–65.9) | 6,669 MiB |
| NautilusTrader, Rust, loaded first | 76.8 (72.4–81.2) | 65.1 (57.2–73.0) | 8,166 MiB |
| AmiBroker, 97 instruments | 32.9 (31.9–33.6) | 9.5 (8.4–10.1) | 1,414 MiB |

| BTCUSDT, 131,040 candles | First run | Repeat run | Memory |
|---|---:|---:|---:|
| This engine | 0.09 | 0.05 | 9 MiB |
| NautilusTrader, Rust, read in chunks | 1.01 | 0.52 | 105 MiB |
| NautilusTrader, Rust, loaded first | 0.89 | 0.28 | 141 MiB |
| NautilusTrader, Python, read in chunks | 11.39 | 9.63 | 270 MiB |
| NautilusTrader, Python, loaded first | 11.07 | 8.41 | 264 MiB |
| AmiBroker | 1.86 | 0.13 | 108 MiB |

A first run includes starting the program, with its files and the candles removed
from the Windows file cache. A repeat run uses the same process again.

- `expected.py` works out the trades separately. This engine and both Rust modes
  of NautilusTrader ended at its account value, 93,293.03 for 100 instruments and
  95,081.39 for BTCUSDT. Python was only run on BTCUSDT.
- AmiBroker is the 6.93 demo with 32-bit prices. It imports text files on each first
  run, fits 97 instruments in its cache and rounds each profit to whole cents.
  Those differences explain its account value. The time its purchase reminder was
  open is not counted.
- Only minute candles were compared, not ticks. NautilusTrader also handles live
  trading and more order types, so it does more work for each candle. Its versions are 1.228.0 for Python and commit
  1e856b1 for Rust.
- Some trials of this engine overlapped with other work on the laptop. Three more
  were added, and no trial was removed. The laptop was not boosting its clock speed.

`docs/engine-map.html` explains the designs side by side. All measurements are in
`benchmarks/nautilus-windows.json`.

`benchmarks/renderer-data.mjs` and `renderer-run.mjs` compare candle renderers.
Results named `bte1`, `multiplex`, `transfer` and `dashboard-render` were
measured on the gateway version. Their scripts are in commit 551e1b0.

`web/arrow.js` is Apache Arrow 21.1.0. Its license and notice are
beside it.
