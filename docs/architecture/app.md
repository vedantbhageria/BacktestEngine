# App: settings, runs, HTTP, dashboard, desktop

Crate `charting`, package and program `backtest_chart_server`. System map: [README.md](README.md). User guide: [charting/README.md](../../charting/README.md).

## Modules

```mermaid
flowchart TB
  toml["backtest.toml and --set"] --> panel["control_panel.rs<br/>Settings, RunRequest, RunPlan"]
  main["main.rs"] --> panel
  main --> data
  main --> server["server.rs: routes"]
  server --> http["http.rs: connections"]
  server --> runs["run_manager.rs: one run, start to end"]
  server --> pages["chart_pages.rs: Arrow pages"]
  runs --> panel
  runs --> data["data_manager.rs: symbols, files"]
  runs --> strategies["strategy_manager.rs"]
  strategies --> ema["ema_crossover.rs"]
  strategies --> replay["replay.rs: threads, Summary"]
  replay --> sandbox["sandbox_builder.rs: dials to SandboxSettings"]
  ema --> recorder["recorder.rs: what a run records"]
  recorder --> history["account_history.rs: equity, cash, fills"]
  recorder --> results["results.rs: memory budget"]
  runs --> results
  runs --> saved["saved_runs.rs: Parquet on disk"]
  saved --> history
  pages --> results
  stage["stage.rs: Stage, Failure"]
```

`stage.rs` is used by all: `.at(Stage::Data)` attaches the stage to an error.

## Start

```mermaid
sequenceDiagram
  participant P as Parent: shell or desktop
  participant M as main.rs
  participant D as DataManager
  participant S as Server
  P->>M: backtest_chart_server backtest.toml --set name=value --exit-with-parent
  M->>M: read and check settings, log them
  opt --exit-with-parent
    M->>M: thread: exit when standard input closes
  end
  M->>D: open: list instruments of data.folder
  M->>S: bind app.listen
  M-->>P: stdout: Backtest engine ready at http://ADDRESS/
  S->>S: serve: one thread per connection
```

The desktop app waits for the text `ready at http://`. Do not change that line without changing `charting/desktop/backend.cjs`. Everything else goes to stderr.

## Settings

`backtest.toml` is parsed alone first, so errors have line numbers, then `--set` values are applied, then everything is checked. Unknown names stop the start. Missing ones use the default. Relative folders count from the folder of the file. A change needs a restart; a run request can override only symbol, fast, slow, lots, dates and summary-only.

| Setting | Default | Allowed | Goes to |
|---|---|---|---|
| `app.listen` | 127.0.0.1:18765 | loopback address | `server::listen` |
| `app.web_folder` | empty | folder; empty = built-in page | `web_file` |
| `data.folder` | data/crypto | market folder | `DataManager` |
| `data.runs_folder` | data/runs | folder; empty = do not save | `SavedRuns` |
| `data.market` | Synthetic Binance | name | `MarketRegistry` |
| `data.default_symbol` | BTCUSDT | instrument or `ALL` | `RunPlan` |
| `strategy.name` | ema_crossover | the only one | `StrategyName` |
| `strategy.fast`, `strategy.slow` | 20, 50 | 1 ≤ fast < slow ≤ 10,000 | `ema_crossover::check` |
| `strategy.quantity` | 0.05 | 1 to 1,000,000 lots | `quantity_lots` |
| `sandbox.execution.fill_at` | next_open | next_open, next_close, same_close | `CandleModel` |
| `sandbox.execution.latency_ms` | 0 | 0 to one day; 0 with same_close | `latency_ns` |
| `sandbox.execution.spread_percent` | 0.1 | 0 to below 100 | `SpreadModel::FixedPercent` |
| `sandbox.execution.slippage_percent` | 0.05 | 0 to below 100 | `SlippageModel` |
| `sandbox.execution.volume_participation_percent` | 10 | above 0 to 100 | `LiquidityModel` |
| `sandbox.execution.unfilled_market_orders` | cancel | cancel, keep | `MarketTimeInForce` |
| `sandbox.execution.limit_fill` | trade_through | trade_through, touch, queue_ahead | `RestingLimitModel` |
| `sandbox.execution.queue_ahead_lots` | 0 | lots | `RestingLimitModel::QueueAhead` |
| `sandbox.account.currency` | USDT | name | `CollateralAccount` |
| `sandbox.account.starting_cash` | 100000 | above 0 | `initial_cash` |
| `sandbox.account.fee_percent` | 0.1 | steps of 0.01 | `fee_bps` |
| `sandbox.account.market_order_buffer_percent` | 6 | steps of 0.01 | `market_order_buffer_bps` |
| `sandbox.account.cash_shortfall` | cancel | cancel, keep | `CashShortfallPolicy` |
| `sandbox.account.margin` | cash | cash, fixed | `MarginModel` |
| `sandbox.account.initial_margin_percent`, `maintenance_margin_percent` | 100, 100 | initial not below maintenance | `MarginModel::Fixed` |
| `sandbox.risk.max_order_value`, `max_position_value` | 0 | 0 = off | `RiskLimits` |
| `sandbox.risk.max_daily_loss_percent` | 0 | 0 = off, up to 100 | `RiskLimits` |
| `sandbox.instrument.price_tick` | 0.00000001 | product with the lot must divide 1 | `ExecutionUnits`, `InstrumentRisk` |
| `sandbox.instrument.quantity_lot` | 0.001 | as above | the same |
| `engine.max_parallel_runs` | 0 | 0 = half the cores, 2 to 4 | `RunSlots` |
| `engine.chart_result_mb` | 1024 | above 0 | `ResultStore` |
| `engine.result_wait_seconds` | 30 | seconds | `ResultStore` |
| `engine.order_storage` | full | full, slots | `enable_slot_orders` |
| `engine.scratch_folder` | empty | folder; empty = system temp | order archive |
| `engine.timestamps_per_block` | 64 | 1 to 65,536 | `CommunicationSettings` |
| `engine.queue_blocks` | 8 | power of two, 2 to 65,536 | the same |
| `engine.queue_wait` | adaptive | adaptive, spin, yield | `WaitPolicy` |
| `engine.queue_spin_attempts`, `queue_yield_attempts` | 128, 32 | counts | `WaitPolicy::Adaptive` |

All instruments share one cross-margin account named "Chart sandbox" and the same tick, lot and fee.

## One run

```mermaid
sequenceDiagram
  autonumber
  participant B as Browser
  participant R as RunManager
  participant D as DataManager
  participant C as ResultStore
  participant X as replay.rs
  participant F as SavedRuns
  B->>R: POST /api/backtest, header X-Backtest-Request: run
  R->>R: panel.plan: complete, checked RunPlan, logged (settings)
  R->>R: RunSlots take: wait in order for a free place, or refuse (queue)
  R->>D: load: open candle files, same minutes for all (data)
  opt not summary only
    R->>C: reserve chart memory before allocating (results)
  end
  R->>X: strategy_manager::run (strategy, sandbox)
  X->>X: reader, producer and engine threads (replay)
  X->>X: flush order archive, check completeness, Summary
  X-->>R: Replayed: data, recorder, positions, summary
  opt not summary only
    R->>F: save fills.parquet, then account.parquet
    Note over R,F: A failed save is logged and returned as save_error, the run succeeds
    R->>C: settle the charge, insert the run
  end
  R-->>B: JSON
```

The words in brackets are the `Stage` an error there reports. The run works on the thread of the HTTP request, so a request lasts as long as its wait and its run. There is no cancel and no progress report. A run whose page has closed still takes its turn.

At most `MAX_WAITING_RUNS` (64) runs wait for a slot, first come, first served. One more is refused at once with stage `queue`. Waiting runs hold a connection each, and the limit leaves most of the 256 connections for other requests. `wait_ms` is the time spent waiting for a slot and for chart memory; `compute_ms` excludes both.

A run is complete only if every candle was recorded once and the engine counted two events per candle. Otherwise it fails with "Incomplete replay".

### Strategy: EMA crossover

Indicators by position: 0 fast EMA, 1 slow EMA, 2 crossed up, 3 crossed down. Long only. Ignores signals before `slow` candles. Buys `quantity_lots` when flat, sells the whole position on a cross down, and has at most one working order per instrument. A signal that arrives while an order waits is counted and dropped.

### Recorder

Strategies report through `Recorder` and stay free of storage. `begin_bar` once per timestamp stores equity and cash; `bar` stores both EMAs and the signal of one instrument; `fill` stores a fill. With `same_close` a fill belongs to the candle already stored, so `fill` corrects that entry. Callbacks cannot fail, so `Recorder::error` holds the first error and the replay loop stops on it.

`InstrumentSeries` has exactly `fast`, `slow` and `signals`. A strategy with other indicators needs changes here, in `chart_pages.rs`, `charting/web/candles.js` and `charting/web/chart.js`.

## Result memory

```mermaid
stateDiagram-v2
  [*] --> Reserved : reserve(bytes), may wait or evict
  Reserved --> Reserved : fill lists grow: take from the spare, then the budget
  Reserved --> Stored : settle to the real size, insert
  Stored --> Pinned : get: a chart or account request reads it
  Pinned --> Stored : reader done
  Stored --> Evicted : space needed, oldest first
  Reserved --> [*] : run failed
  Evicted --> [*]
```

- One byte counter covers running captures, stored runs and pinned runs. `Charge` is the last field of `StoredRun`, so bytes return only after the buffers are freed.
- A first reservation waits up to `engine.result_wait_seconds`. Growth never waits for other captures, only for readers, so two growing runs cannot block each other.
- A run larger than the whole limit is refused at once.
- An equal run replaces the stored one with the same name.

## Saved runs

Folder name: `SYMBOL_strategy_CODE`, or `N-instruments_strategy_CODE`. The code is FNV-1a over the run's details and the change times of its candle files, so equal runs have equal names and are saved once.

| File | Content |
|---|---|
| `fills.parquet`, written first | `symbol`, `candle_time`, `time`, `side`, `price`, `quantity`, `order_id`; the fills of one instrument follow each other |
| `account.parquet`, written last | `candle_time`, `equity`, `cash`; notes `run` (JSON details) and `candle_files` |

An interrupted save has no readable `account.parquet`, so it is counted as unreadable and not listed; running it again completes it. Candle series are not saved. Holdings are added up from fills and priced from the candle files, which must have the same change time; otherwise they have no value and `unpriced` says why. An id may only hold letters, digits, `-` and `_`.

## HTTP

| Route | Parameters | Answer |
|---|---|---|
| `GET /api/symbols` | | JSON list of names |
| `GET /api/settings` | | the settings as JSON |
| `POST /api/backtest` | `symbol`, `fast`, `slow`, `lots`, `start_date`, `end_date`, `summary_only` | run JSON, below |
| `GET /api/chart` | `run_id`, `symbol`, `days` (default 7, up to 91), `offset`, `rows`. With `rows`: that page, plus an overview of the last `days` days unless `days=0`. Without: the last `days` days | Arrow IPC file |
| `GET /api/account` | `run_id`, `candle` from the start of the run | `equity`, `cash`, `holdings` (`symbol`, `quantity`, `value`), `unpriced` |
| `GET /api/runs` | | `folder`, `bytes`, `unreadable`, `runs`, latest first |
| `GET /api/run` | `run_id` | run JSON plus `curve`, which is null while charts are in memory |
| `GET /` and page files | | the 13 files of `WEB` |

Run JSON: `strategy`, `positions`, `symbols`, `fast`, `slow`, `quantity`, `interval_ms`, `first_open_ms`, `last_open_ms`, `total_bars`, `instrument_count`, `slippage_percent`, `summary`, `sandbox`, and `run_id` (null for summary only), `summary_only`, `compute_ms`, `wait_ms`, `save_error`. `summary`: `initial_equity`, `final_equity`, `cash`, `open_positions`, `realized_pnl`, `fees`, `signals`, `orders`, `rejected_orders`, `risk_rejections`, `fills`.

Chart file: columns `time` (opening, ms), `open`, `high`, `low`, `close`, `volume`, `ema_fast`, `ema_slow` (may be null), `signal` (1, -1, 0), `equity`. Schema note `chart` is JSON: `symbol`, `position`, `fills`, `run_id`, `offset`, `total_rows`, and optionally `overview` with `range_start`, `rows`, `first_time`, `last_time`, `equity`, `fill_count`, `recent_fills` (12).

| Status | When |
|---|---|
| 400 | any `Failure`: `{"error", "stage"}`; stages settings, data, sandbox, strategy, replay, results, charts |
| 503 | a `Failure` with stage queue: too many runs wait already |
| 403 | run request without the header `X-Backtest-Request: run`; other websites cannot send it |
| 404, 405 | unknown path, wrong method |
| 500 | a panic in one request; the server goes on |

`http.rs` is a small HTTP/1.1 server: one thread per connection, at most 256, which counts a connection until its last reply is sent or it closes, requests up to 16 KiB, no request bodies. Pages may load scripts from this server only. There is no login, so rule 14 in the README matters.

## Log lines

`SOURCE | STAGE | MESSAGE` on stderr, for example `run 3 | replay | ...`. A run writes `plan`, `data`, `replay` (with run time and waiting time), `saved` or `not saved`, `results`, or `failed at STAGE`.

## Dashboard

```mermaid
flowchart TB
  app["app.js<br/>tabs, watchlist, keys, status"] --> ws["workspace.js: Workspace<br/>controls and results of one tab"]
  app --> saved["saved.js: list of saved runs"]
  app --> engine
  ws --> account["account.js: AccountPanel"]
  ws --> chart["chart.js: Chart<br/>layers candles, pointer, equity"]
  ws --> candles["candles.js: History<br/>pages, merged levels, cache"]
  ws --> engine["engine.js<br/>only file that calls the server"]
  chart --> candles
  chart --> renderer["renderer.js: CandleRenderer<br/>WebGL 2, else 2D canvas"]
  account --> engine
  saved --> engine
  candles --> engine
  candles --> arrow["arrow.js 21.1.0, not ours"]
  format["format.js: numbers, dates, table rows"]
```

Plain JavaScript modules, no build step, compiled into the program with `include_bytes!`. For editing use `--set app.web_folder=charting/web` and reload.

```mermaid
stateDiagram-v2
  [*] --> connecting
  connecting --> online : symbols and settings loaded
  connecting --> offline : request failed
  online --> offline : request failed
  offline --> online : retry every 400 ms succeeds
  online --> online : check every 3 s
```

- Requests time out after 20 s, except a backtest, which has no limit.
- `runBacktest` in `engine.js` sends four runs at a time (`RUNS_AT_ONCE`) and keeps the rest in the page, shown as Waiting. A browser opens six connections per server, so two stay free for charts and the engine check. Each browser tab counts for itself, but the six connections are shared by all tabs.
- Pages hold `PAGE_SIZE` 1024 candles. When candles would be narrower than a pixel, neighbours are merged into levels of 2, 4, up to 1024, so a frame costs the same at any zoom. The cache holds about 1.5 million rows.
- Charts of a run that is no longer in memory cannot be loaded; saved runs then show totals, curve and account only.

## Desktop window

Electron app in `charting/desktop`. It adds a window and a supervisor, no trading logic.

```mermaid
stateDiagram-v2
  [*] --> Starting : LocalEngine start, app.listen port 0
  Starting --> Ready : ready line within 30 s
  Starting --> Failed : first start exits, page explains it
  Failed --> Starting : Try again
  Ready --> Waiting : engine exits
  Waiting --> Restarting : after 250, 1000, 3000, then 5000 ms
  Restarting --> Ready : same address, page reconnects
  Restarting --> Waiting : exits again
  Ready --> [*] : window closed
```

- The engine stops when its input pipe closes, so it cannot outlive a crashed window.
- `engine.log` moves to `.old` at 5 MiB when the engine starts.
- The page is sandboxed without Node. `app:retry`, `app:settings` and `app:log` links exist only on the failure page.
- `BACKTEST_BENCHMARK_PORT`, `BACKTEST_BENCHMARK_DATA` and `BACKTEST_BENCHMARK_PANEL` are for the check script.
- `build-native.ps1` builds for this computer's processor; `package.ps1` makes `release/Backtest Engine` with the dataset and keeps the user's `backtest.toml`. The packaged program may not run on an older processor.

Details: [charting/desktop/README.md](../../charting/desktop/README.md).
