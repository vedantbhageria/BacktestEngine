# Backtest chart adapter

The Go gateway serves the browser UI. Commands travel over a persistent Unix
domain socket to the Rust process using length-prefixed Protocol Buffers
defined in `proto/control.proto`. Rust owns all replay and portfolio state.

The default gateway mode is multiplexed. Every request carries a nonzero
request ID, and the gateway routes out-of-order replies to the originating
HTTP request over a single persistent socket. Only frame writes are serialized.
Rust can serve chart requests while independent strategies execute. The worker
limit for concurrent strategies is two to four, depending on available CPUs.
Each Windows Arrow section is tracked independently until the gateway
acknowledges its mapping. The serial baseline is available with
`-ipc-mode serial` (request ID zero). The HTTP response includes
`X-Backtest-IPC-Mode` for verification.

## Compact order history

Set `BTE_COMPACT_ORDERS` on the Rust server before starting a replay.

| Setting | Active index | Archival |
|---|---|---|
| Unset | Full history | None |
| `1` | Hash map | Synchronous |
| `async` | Hash map | Background writer |
| `slots` | Generational slots with overflow | Background writer |

Both background modes use three reusable buffers. For any archive mode,
allow 104 bytes per submitted order in the transfer
directory. Full order history remains the default. Chart capture and summary
mode are separate choices. See [storage behavior and benchmarks](../docs/order-retention.md).

## Chart result budget

Full-chart runs share a 1,024 MiB budget. Set `BTE_CHART_RESULT_MB` on the Rust
server to a different whole number of MiB. A 13,104,000-bar run reserves about
228 MiB, so the default keeps about four of them, or many smaller runs.

Memory is reserved before a run starts and covers stored results, runs in
progress and results being read. When space is short, the oldest result with no
active reader is removed and its run ID expires. If active runs or readers hold
the space, a new run waits up to 30 seconds and then fails with an error. A run
larger than the whole budget is refused before it starts. Summary-only runs
reserve nothing. The budget excludes replay working memory, order history and
Arrow transfer buffers. After each full-chart run, the server logs the stored
run count, reserved memory and eviction count to stderr.

## Build

Run `cargo build --release` in charting, and `go build -o backtest_gateway .`
from the gateway directory on Linux. The gateway can also be cross-compiled
from Windows using `GOOS=linux GOARCH=amd64 CGO_ENABLED=0`. The Go protocol
bindings were generated with protoc and protoc-gen-go v1.36.5. The browser's
vendored Apache Arrow 21.1.0 decoder is accompanied by its license and notice.

## Start on the VM

Run both processes with the same VM user. The deployment reuses the existing
Rust target directory.

```sh
CARGO_TARGET_DIR=/home/ubuntu/BacktestEngine/benchmarks/parquet_page_benchmark/target RUSTFLAGS="-C target-cpu=native" ~/.cargo/bin/cargo build --release --offline
mkdir -p -m 700 /home/ubuntu/BacktestEngine/.runtime /dev/shm/backtest-chart-ubuntu
/home/ubuntu/BacktestEngine/benchmarks/parquet_page_benchmark/target/release/backtest_chart_server /home/ubuntu/BacktestEngine/data/synthetic/crypto_1m_2026-09-21_to_2026-12-21 /home/ubuntu/BacktestEngine/.runtime/chart.sock /dev/shm/backtest-chart-ubuntu /home/ubuntu/BacktestEngine/benchmarks/scheduler_benchmark/target/release/scheduler_benchmark /home/ubuntu/BacktestEngine/.cache/schedules
```

In another terminal, start the gateway.

```sh
/home/ubuntu/BacktestEngine/charting/gateway/backtest_gateway -listen 127.0.0.1:18765 -socket /home/ubuntu/BacktestEngine/.runtime/chart.sock -transfer-dir /dev/shm/backtest-chart-ubuntu -web /home/ubuntu/BacktestEngine/charting/web
```

## Connect from the laptop

Replace the capitalized names with your own SSH jump host and VM details.

```sh
ssh -N -L 127.0.0.1:18765:127.0.0.1:18765 -J JUMP_USER@JUMP_HOST VM_USER@VM_ADDRESS
```

Open http://127.0.0.1:18765/ while the tunnel is active.

The default strategy buys 0.05 units after EMA20 crosses above EMA50 and exits when it crosses below. It begins with 100,000 USDT and uses simulated next-open fills, 0.05% slippage, 0.10% commission and 10% volume participation. Use From and Through to select the backtest dates in UTC. Both dates include the whole day, based on candle opening time. Leave either field blank to use the available history on that side. Indicators, orders and portfolio accounting start fresh at the first selected candle. The 1D, 7D, 30D and All buttons change the chart view within the completed run.

Choose **Summary only** in Results for final portfolio metrics and per-instrument positions. This runs the same indicators, orders and fills over the selected dates. It skips chart history and uses no chart storage slot. Choose **Full charts** (the default) and rerun to inspect individual trades or open a chart workspace.

The research workspace supports independent strategy instances with separate
parameters, results, and portfolios. Add a strategy, select its universe, and
press Run strategy. Add a chart from a completed strategy to reuse its
immutable run ID without replaying. Charts have independent symbol, range,
viewport and GPU buffers. Select a workspace from the navigator, or use the
watchlist to change its instrument. Tile / stack switches the workspace
arrangement. Older run IDs can expire when the chart result budget fills.

## API and result lifetime

| HTTP endpoint | Rust command | Result |
|---|---|---|
| GET /api/symbols | ListSymbols | Instrument list |
| POST /api/backtest | RunBacktest | Run ID, strategy totals, computation time |
| GET /api/chart | GetChartData | Binary Arrow IPC file |
| POST /api/schedule/clear | ClearReplayIndex | Clear status |

Backtest requests take `symbol` (or `ALL`), `fast`, `slow` and `lots` query
parameters. Optional `start_date` and `end_date` use `YYYY-MM-DD` in UTC.
Set `summary_only=true` to return totals and `positions` in `symbols` order
with `run_id: null`. Omitting this flag produces a chartable run by default.
The response includes the actual first and last candle opens in Unix milliseconds
(`first_open_ms` and `last_open_ms`). Chart offsets start at zero within that
run. Reversed dates and empty selections return HTTP 400. Backtests require the `X-Backtest-Request: run` header. Chart requests
take `run_id`, `symbol` and either `days` or `offset` and `rows`. Clear
requests require `X-Chart-Cache: clear`.

The dashboard requests the last visible page (1,024-bar page size) when
opening a symbol or history range. Its initial Arrow request includes the
selected `days` value and receives compact equity extrema, recent fills,
and the range length in schema metadata. Further aligned `offset`/`rows`
requests set `days=0`. Adjacent missing pages are coalesced and retained
within the active chart. Nearby pages are prefetched near a viewport boundary.

WebGL 2 renders candlestick bodies, wicks and volume using instanced
geometry. Each loaded page gets one GPU buffer, and zoom/pan changes the
projection uniforms and visible instance ranges. Grid, annotations and
crosshair use independent Canvas layers. Moving the crosshair leaves the
candle buffers and chart layers intact.

Every explicit backtest computes the strategy from scratch. Rust retains the
recent full-chart results within a byte budget, including each instrument's
indicator values, signals and fills, the shared equity curve and the selected
Parquet row bounds.
The engine reads matching minute candles in batches of up to 2,048 per instrument.
Chart pages read their own slices from the source file. Rerun the strategy if
the file changes. Indicator and equity histories grow with the selected range.
Switching instruments and time ranges reads the existing result. On Linux and
macOS Rust writes the requested slice as an uncompressed Arrow IPC file. Linux
uses the configured RAM-backed transfer directory. Go maps the file read-only,
streams its bytes, and removes the file after the response. On Windows Rust
writes directly into a named pagefile-backed memory section. Go opens a
read-only view and acknowledges ownership over the domain socket. Rust can
then release the original mapping. Both platforms retain the same Arrow file
format and Protobuf contract.

Each strategy instance has one computation timer covers request handling in Rust, data
preparation, strategy processing and result collection. Chart slicing,
transport and rendering occur after computation. All instruments share one
100,000 USDT portfolio. The minute streams share an aligned time grid.
Clear replay index targets the existing generated sparse-tick schedule.

## Benchmark

```sh
python3 benchmarks/transfer.py --rounds 5 --output transfer-results.json
```

The benchmark measures repeated Protobuf control requests and Arrow slices via
the local Go gateway. The chart response's Server-Timing header reports the
IPC call (including Arrow slice construction) and the mmap operation.

### Concurrent IPC benchmark

Run `node charting/desktop/benchmark-multiplex.cjs` on Windows after building native
binaries. On the VM, launch a gateway for each mode and invoke
`python3 charting/benchmarks/multiplex.py --url http://127.0.0.1:18766 --mode serial --rounds 3 --output serial.json`
(or `--mode multiplex`). Each mode warms the candle cache, then measures
twelve concurrent 1,024-bar slices alone and during two simultaneous
13,104,000-bar strategy runs with different EMA parameters. Each chart
payload is checked against its idle counterpart. Results are in
`benchmarks/multiplex-{windows,linux}-{serial,multiplex}.json`.

Median of three rounds (milliseconds):

| Platform | Mode | Idle chart p50 | Mixed chart p50 | Mixed chart p95 | Mixed workload |
|---|---|---:|---:|---:|---:|
| Windows | Serial | 5.88 | 6807.31 | 6808.89 | 6963.05 |
| Windows | Multiplex | 5.65 | 7.61 | 8.87 | 3823.61 |
| Linux | Serial | 4.92 | 9558.36 | 9567.42 | 9731.72 |
| Linux | Multiplex | 6.52 | 12.15 | 17.78 | 6152.84 |

The strategies produced identical summaries under both modes on each machine.
All twelve mixed-workload chart requests completed before either strategy in
every multiplexed round. The desktop smoke benchmark,
`node charting/benchmarks/multiplex-ui.mjs`, verifies four WebGL chart panes
and an interactive viewport update during two full-market backtests.

### Laptop renderer benchmark

From the repository root, retrieve the dataset over the existing VM tunnel and
run the local Chromium benchmark:

```powershell
node charting/benchmarks/renderer-data.mjs
$env:RENDER_BENCH_PWSH = (Get-Command pwsh).Source
node charting/benchmarks/renderer-run.mjs
```

The renderer benchmark loads the last seven days for each of the 100
instruments and the entire 91-day BTC history. It compares one full-size
candlestick chart and a 100-chart overview at 1440 × 900 physical pixels.
Each renderer uses the same pan/zoom trajectory, data, price scaling, and
candlestick geometry. Two 6.5-second rounds follow a one-second warm-up.
The results include CPU submission time, animation frame intervals, Chromium
CPU time, process memory, and Windows GPU-engine utilization. GPU use is
reported as the busiest browser-owned GPU engine for each sample.
The raw results are saved to `benchmarks/renderer-results.json`.

The actual dashboard benchmark is available with
`node charting/benchmarks/dashboard-render.mjs webgl` while the VM tunnel is
active. Its report includes chart transfers, warm pan/zoom timings,
page-cache checks, and crosshair-only redraw counts.

The native desktop build and platform-specific build instructions are in
[desktop/README.md](desktop/README.md). The Windows application starts its own
Rust and Go processes and reads the included Parquet dataset locally.
