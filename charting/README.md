# Backtest chart adapter

The Go gateway serves the browser UI. Commands travel over a persistent Unix
domain socket to the Rust process using length-prefixed Protocol Buffers
defined in `proto/control.proto`. Rust owns all replay and portfolio state.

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

```sh
ssh -N -L 127.0.0.1:18765:127.0.0.1:18765 -J theonealpha@theonealpha ubuntu@192.168.122.10
```

Open http://127.0.0.1:18765/ while the tunnel is active.

The default strategy buys 0.05 units after EMA20 crosses above EMA50 and exits when it crosses below. It begins with 100,000 USDT and uses simulated next-open fills, 0.05% slippage, 0.10% commission and 10% volume participation. The date-range controls select chart history and strategy metrics cover the complete dataset.

## API and result lifetime

| HTTP endpoint | Rust command | Result |
|---|---|---|
| GET /api/symbols | ListSymbols | Instrument list |
| POST /api/backtest | RunBacktest | Run ID, strategy totals, computation time |
| GET /api/chart | GetChartData | Binary Arrow IPC file |
| POST /api/schedule/clear | ClearReplayIndex | Clear status |

Backtest requests take `symbol` (or `ALL`), `fast`, `slow` and `lots` query
parameters and require the `X-Backtest-Request: run` header. Chart requests
take `run_id`, `symbol` and either `days` or `offset` and `rows`. Clear
requests require `X-Chart-Cache: clear`.

Every explicit backtest computes the strategy from scratch. Rust retains the
last three immutable results, including each instrument's indicator values,
signals and fills, the shared equity curve and references to decoded candles.
Switching instruments and time ranges reads the existing result. Rust writes an
uncompressed Arrow IPC file containing only the requested slice in a RAM-backed
directory. Go memory-maps the file read-only, unlinks it and streams its bytes
to the browser. Completed mappings are released when the request ends.

The single UI computation timer covers request handling in Rust, data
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
