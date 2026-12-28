# Tests, benchmarks, gaps and history

System map: [README.md](README.md).

## Tests

There is no continuous integration and no workspace; run each crate. In Git Bash, `cargo` may need `export PATH="$HOME/.cargo/bin:$PATH"`.

```sh
cargo test --release
cargo test --release --manifest-path market_data/Cargo.toml
cargo test --release --manifest-path tick_replay/Cargo.toml
cargo test --release --manifest-path live_data/Cargo.toml
cargo test --release --manifest-path charting/Cargo.toml
node docs/architecture/check.mjs
```

A change in the core can break every crate, so run all five.

| Where | Covers |
|---|---|
| each file in `src/`, below `mod tests` | its own rules; `event_engine.rs`, `execution.rs`, `portfolio.rs` and `risk.rs` test the whole order path |
| `docs/custom-indicators.md` | its examples are compiled and run as doctests |
| `market_data/src/candles.rs`, `lib.rs` | layout, missing minutes, changed files, streaming equals paging |
| `tick_replay/tests/replay.rs` | merge order, ties, look-back at ticks, oversized times, broken input |
| `live_data/tests/live.rs` | live equals replay of its recording, stuck receivers, crash repair, cut logs, midnight, gaps, late events |
| `charting/src/run_test.rs` | whole runs, below |
| `charting/src/results.rs`, `http.rs`, `control_panel.rs`, `sandbox_builder.rs` | memory budget, requests, settings, default dials |

`run_test.rs` guards the promises that cross crates:

| Test | Promise |
|---|---|
| `order_storage_and_queue_settings_never_change_a_result` | rule 12 |
| `every_fill_has_the_candle_and_price_its_setting_names` | meaning of `fill_at` |
| `stored_runs_are_charged_exactly_and_a_full_budget_stops_the_replay` | memory budget |
| `the_account_is_right_at_every_candle_and_the_same_from_disk` | account look-back |
| `saved_runs_are_listed_reopened_and_never_doubled` | saved runs |
| `an_incomplete_or_impossible_save_never_costs_a_run` | failed saves |
| `failures_name_their_stage` | error stages |
| `waiting_runs_leave_the_server_free_and_all_finish` | run limit, refusal, other requests while runs wait, waiting time |
| `runs_start_in_the_order_they_came` | first come, first served |
| `every_kind_of_sandbox_dial_reaches_the_simulation` | settings |
| `risk_limits_block_orders_and_are_counted` | risk limits |
| `candles_recorded_live_give_the_same_backtest` | recorder to app |
| `eight_hundred_recorded_instruments_run_together` | many instruments |

Scripts that need a browser or a package:

| Script | Does |
|---|---|
| `charting/benchmarks/dashboard-check.mjs` | starts the release server, compares every candle, signal and fill on the page, restarts it halfway |
| `charting/benchmarks/dashboard.mjs` | measures opening, switching, panning, zooming |
| `charting/benchmarks/run-queue.mjs` | starts 14 full runs together, measures chart loading and time shown as offline |
| `charting/desktop/check.mjs` | breaks the packaged Windows app and checks that it recovers |

## Benchmarks

| Path | Measures |
|---|---|
| `benchmarks/execution_replay.rs` | shared harness: queue, engine, simulator, one strategy |
| `benchmarks/replay_comparison.rs` | one thread against the block queue |
| `tick_replay/examples/compare.rs` | the same with ticks from Parquet |
| `benchmarks/market_state_layout.rs` | columns of `MarketState` |
| `benchmarks/order_retention.rs`, `order_retention.py` | order storage: time and memory |
| `benchmarks/active_lookup.rs` | order lookup; needs commit 755de2a |
| `benchmarks/parquet_page_benchmark` | Parquet pages, dense replay, SIMD and ring indicators |
| `benchmarks/scheduler_benchmark` | merging sparse events, cached schedule |
| `benchmarks/btc_ms_parquet.py`, `timestamp_row_groups.py`, `row_group_ipc.py`, `timestamp_kernels.c` | timestamp formats |
| `benchmarks/generate_crypto_minutes.py` | makes the synthetic candles; a tool, not a measurement |
| `charting/benchmarks/nautilus` | this engine, NautilusTrader and AmiBroker on the same crossover |
| `charting/benchmarks/standalone.py` | app against the former gateway version |
| `live_data/examples/live_speed.rs` | live events per second and delay |
| `charting/benchmarks/renderer-data.mjs`, `renderer-run.mjs`, `renderer-counters.ps1` | candle renderers compared |

Reference numbers, medians on the owner's Windows laptop: 13,104,000 candles of 100 instruments take 4.6 s on a first run and 3.3 s on a repeat, with 144 MiB in the engine comparison; a stored full-chart run of that size keeps about 228 MiB. NautilusTrader in Rust took 55 to 77 s; AmiBroker 32.9 and 9.5 s with 97 instruments. Compare only runs made on the same machine at the same time.

## Performance rules

1. No allocation, lock or system call per event. Buffers are made at the start and swapped.
2. Keep `#[inline(always)]` on `ExecutionSimulator::candle` and `ExecutionSimulator::matching`.
3. Each strategy is a separate `CentralEventEngine<S>`; do not turn `Strategy` into a trait object in the event loop.
4. Keep both ends of the queue on separate 128-byte lines.
5. Look-back costs time: a 3.1 s run took 3.9 to 4.0 s with 10 or 50 observations and 4.3 s with 1,000. Leave it at 0 when unused.
6. The queue default is 8 blocks of 64 timestamps. `benchmarks/execution_replay.rs` compares block sizes; use it before changing the default.
7. Measure before and after a change of `event_engine.rs`, `execution.rs`, `spsc.rs`, `indicator_plan.rs` or `portfolio.rs`.

## Does not exist yet

Do not assume any of these:

- a connection to an exchange, for data or orders; adapters for a broker's order reports
- order-rate limits and a manual stop switch
- venue margin schedules, funding, settlement, liquidation
- a strategy language, optimisation over parameters, more than one strategy in the app or in one engine
- ticks, quotes or depth in the app; a file format for quotes or depth
- candles other than one minute
- choosing or drawing indicators in the app beyond the two EMAs
- cancelling a run or seeing its progress
- continuing a run or live strategy after a restart
- reading the aggressor from tick files

Known open work is in Plane, project BTE. As of 2026-12-28 the backlog held: size snapshot storage for sparse tick bursts (BTE-5), measure decoder stalls in sparse tick replay (BTE-8), reduce scans of inactive working orders (BTE-9).

## Removed or not built

| Design | State | Reason or replacement |
|---|---|---|
| Go gateway, domain socket, shared memory | removed; last in commit 551e1b0 | one local program needs no link between processes |
| Order storage `compact` and `background` | removed; last in commit 755de2a | `slots` does the same work; the names now mean `slots` |
| One candle file per instrument | replaced by monthly files | `import_candles` converts it |
| `BTE_COMPACT_ORDERS`, `BTE_CHART_RESULT_MB` | no longer read, a warning is printed | `engine.order_storage`, `engine.chart_result_mb` |
| Arrow for bulk data, SBE for live, Protobuf for control | proposal in `docs/data-formats.md` and `docs/ipc-notes.md` | only Arrow is used, for chart pages |
| Lazy evaluation of `IndicatorUsage::Optional` | role recorded, not used | everything is calculated |

Commit 551e1b0 and 755de2a are needed only to repeat old measurements.

## Other documents

| File | Content |
|---|---|
| [engine-architecture.md](../engine-architecture.md) | the design in prose, with reasons |
| [engine-memory-map.md](../engine-memory-map.md) | what is in memory and who owns it |
| [custom-indicators.md](../custom-indicators.md) | guide with compiled examples |
| [order-retention.md](../order-retention.md), [active-slots.md](../active-slots.md) | order storage and its measurements |
| [project-overview.md](../project-overview.md) | goal of the project |
| [rust-simd-cache-checklist.md](../rust-simd-cache-checklist.md) | rules for cache and SIMD work |
| `docs/engine-map.html` | this engine beside NautilusTrader and AmiBroker, for people |
