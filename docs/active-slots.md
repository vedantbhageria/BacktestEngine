# BTE-10 · Generational order and reservation slots

Set `engine.order_storage = "slots"` in `backtest.toml`, or call
`engine.enable_slot_orders(path)?` before submitting orders. The mode uses
the existing [bounded asynchronous archive](order-retention.md). The engine
still requires a successful `engine.flush_order_archive()?` before accepting
a replay result. Full history is the default. The `async` mode in the measurements below used
hash maps for both active indexes and was the closest performance control. It
has since been removed, so repeating its part needs commit 755de2a.

## How IDs map to slots

Each engine assigns consecutive external order IDs starting at one. The two
indexes split `id - 1` into a slot (remainder modulo 256) and generation
(integer quotient). The order index stores the location of the working record
in the dense vector. The reservation index stores the reservation itself.
An ID can only read or remove a primary entry when its generation matches.
No exchange protocol, command, report or archive field changes.

For example, orders 1 and 257 both use slot zero. If order 1 is still live,
order 257 goes into an overflow hash map keyed by its entire zero-based ID.
The lookup checks the primary generation first and then overflow. An update
can move an overflow entry back into an empty primary slot. Closing an order
removes just that ID and updates the dense location of any order moved by
swap removal. The simulator retains FIFO execution priority. An old ID
cannot modify a newer order through a stale cancellation or late fill.

```mermaid
flowchart LR
    ID[Order ID minus one] --> Key[Slot and generation]
    Key --> Check{Same generation}
    Check -->|yes| Direct[Primary entry]
    Check -->|no| Spill[Overflow by whole ID]
    Spill -->|order miss| History[Historical lookup]
    Spill -->|reservation miss| Missing[No active reservation]
    Direct --> Release[Remove on terminal report]
    Spill -->|hit| Release
```

256 is a fixed performance choice for this experiment. It does not limit
order count. Sequential groups of 100 active orders fit without collision.
Sparse long-lived IDs can collide even at low concurrency. With 1,024
consecutive live IDs, 768 entries initially use overflow. Both the dense
vector and overflow maps retain high-water capacity.

## How to reproduce

Run from the repository root with Rust and Python on Windows. Use fresh
output names for new measurements.

```powershell
cargo test --release --locked
cargo test --locked --manifest-path charting/Cargo.toml
cargo test --locked --manifest-path tick_replay/Cargo.toml
python benchmarks/order_retention.py replay.csv --run
python benchmarks/order_retention.py overflow.csv --run --overflow
python benchmarks/order_retention.py benchmarks/order_retention_slots_windows.csv
python benchmarks/order_retention.py benchmarks/order_retention_overflow_windows.csv
```

The last two commands validate the saved outputs. The main run also generates
a chart. Add `--removed PATH`, a checkout of commit 755de2a, to include the two
removed modes. All modes use the same Rust optimization settings. The harness uses the label `original` for full history. Five trials
per configuration rotate the first mode. Each process replays 10 million
orders with one or 100 active orders, or 1,024,000 orders in the separate
1,024-active stress case. Compare modes at equal concurrency. The number of
snapshots differs between workloads. The stress run has a shorter history.

The measured machine ran Windows x64 on an Intel Core Ultra 9 185H with
rustc 1.98.0 and -O. Some trials overlapped development builds. Times include
the flush at every checkpoint. Peak process working set excludes external
filesystem cache. Live Rust heap tracks allocated capacity. The synthetic
driver injects deterministic reports, including split fills, cancellations
and venue rejections. These timings do not predict GUI latency or live trading
performance.

## Isolated profile

Measured with `cargo test --release --locked profile_active_lookup -- --ignored --nocapture --test-threads=1`
at commit 755de2a, the last one with the hash index.

Each entry is median nanoseconds per operation across five release samples of
approximately 500,000 operations each. The order lookup borrows a resident
record. The reservation read copies a value. The recycle operation removes
and reinserts a reservation at the same ID. These timings include loop and
black-box overhead. Use the same-build comparisons because compiler layout
and CPU load can change between builds.

| Active | Index | Order lookup | Reservation read | Update | Recycle |
|---:|---|---:|---:|---:|---:|
| 1 | Full | 3.68 | 4.64 | 6.62 | 16.84 |
| 1 | Hash | 20.11 | 19.03 | 25.15 | 50.50 |
| 1 | Slots | 5.10 | 4.90 | 7.07 | 10.73 |
| 100 | Full | 3.77 | 4.96 | 6.73 | 17.06 |
| 100 | Hash | 21.71 | 19.09 | 23.71 | 56.59 |
| 100 | Slots | 4.55 | 4.67 | 6.75 | 10.64 |
| 1,024 | Full | 3.35 | 5.45 | 8.67 | 17.75 |
| 1,024 | Hash | 20.43 | 20.45 | 25.47 | 55.44 |
| 1,024 | Slots | 16.68 | 17.28 | 22.50 | 57.04 |

[Raw profile before and after implementation](../benchmarks/active_lookup_windows.csv)

## Correctness checks

The synthetic benchmark compares callback checksums and exact cash, fees,
realized P&L, equity, lots, callback counts and rejection counts at equal
checkpoints. Separate tests compare each update and every historical record
for 5,003 orders completed out of order, and compare the account and position
after each partial fill and cancellation for 1,024 simultaneous reservations.
The chart server test replays 72,000 synthetic EMA 20/50 bars on two symbols
through the simulator. It compares per-symbol fills, indicator bits, signals,
the equity curve, summaries and positions. Summary-only runs compare final
positions and totals.

## Four-mode results

Median time, elapsed range, throughput, peak working set and final live heap.
The 1,024-active run uses 1,024,000 submissions. Other runs use 10 million.
All 160 main checkpoint rows and 20 overflow results matched within workloads.

| Active | Mode | Seconds | Range (s) | Orders/s | Peak MiB | Heap MiB |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Full | 12.807 | 12.216–14.66 | 780804 | 2821.34 | 3328.004 |
| 1 | Sync hash | 13.661 | 13.197–20.562 | 732031 | 4.41 | 0.13 |
| 1 | Async hash | 13.58 | 12.255–16.59 | 736399 | 4.92 | 0.554 |
| 1 | Async slots | 11.903 | 10.22–24.009 | 840156 | 4.93 | 0.579 |
| 100 | Full | 8.728 | 8.655–16.271 | 1145747 | 2821.36 | 3328.011 |
| 100 | Sync hash | 12.495 | 10.995–15.687 | 800324 | 4.48 | 0.178 |
| 100 | Async hash | 11.993 | 10.475–17.992 | 833793 | 4.99 | 0.602 |
| 100 | Async slots | 8.524 | 7.137–12.225 | 1173177 | 4.96 | 0.604 |
| 1024 | Full | 1.19 | 0.9–1.365 | 860574 | 208.42 | 208.065 |
| 1024 | Sync hash | 1.471 | 1.316–1.763 | 696033 | 5.24 | 0.714 |
| 1024 | Async hash | 1.377 | 1.147–1.49 | 743909 | 5.65 | 1.138 |
| 1024 | Async slots | 1.073 | 0.977–1.496 | 954376 | 5.45 | 0.972 |

The same async writer with slots improved median throughput over async hashing by 14.09% at one active order (4/5 paired wins), 40.70% at 100 (5/5), and 28.29% in the shorter 1,024-order stress case (3/5). Slots beat full history in only 2/5 stress pairs. The one-active slot run ranged from 10.22 to 24.01 seconds. Keep slots opt-in. The results support using them for memory-sensitive replay, especially around 100 active orders. They do not establish a reliable advantage over full history.

At 100 active orders the separate lifecycle test took 876.56 ns/order with both hash maps, 726.52 with only order slots, 756.37 with only reservation slots and 591.49 with both. Both changes contributed. Combined median time per order fell 32.5%. These are five-trial medians with 500,000 submissions per trial, identical async archival, risk checks and report processing. The test excludes snapshots, strategy callbacks and simulator matching. All four configurations matched on final account, position and order counts.

[Lifecycle samples](../benchmarks/order_lifecycle_windows.csv) · [Main trials](../benchmarks/order_retention_slots_windows.csv) · [Overflow trials](../benchmarks/order_retention_overflow_windows.csv)

![Four storage modes](../benchmarks/order_retention_slots_windows.svg)
