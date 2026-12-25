# BTE-4 · Order retention during replay

The default engine keeps all order records in submission order. Choose compact
storage for long backtests when order history would crowd out other work.
Compact storage trades disk space and CPU time for a smaller process heap.

## Enable compact replay

Set `BTE_COMPACT_ORDERS=1` for synchronous archival or
`BTE_COMPACT_ORDERS=async` for background archival on the Rust chart server.
Set `BTE_COMPACT_ORDERS=slots` to pair the same background writer with
[generational slots](active-slots.md) for orders and reservations.
Choose the setting before startup. It applies
to both full chart capture and summary-only runs. The server creates a private
scratch file per replay in its transfer directory. Unset the variable to use
full history again. Chart series have a separate memory cost.

For library use, call `engine.enable_compact_orders(path)?`,
`engine.enable_async_compact_orders(path)?` or `engine.enable_slot_orders(path)?` before the first
submission. Supply a fresh path in an exclusively controlled directory.
After processing all reports, call `engine.flush_order_archive()?` before
returning a successful result. Abort the run on archive errors. Flushing
delivers buffered data to the OS without requiring durable storage. Normal
destruction attempts to delete the file. A crash can leave scratch files.
There is no restart or recovery protocol.

| API | Full history | Compact |
|---|---|---|
| `orders()` | All orders in submission order | Active orders in unspecified order |
| `OrderActions::order(id)` | Borrow any record | Borrow active records and the most recent terminal update |
| `OrderActions::lookup(id)` or `engine.lookup_order(id)` | Copy from memory | Copy from memory or read the terminal record by ID |
| `engine.order_counts()` | Submitted and rejected | Same totals including archived orders |

Strategies that inspect older terminal orders must use owned lookup before
opting in. The desktop EMA strategy only tests whether its last order remains
active. An order missing from the resident set cannot be working.

## Storage and ordering

Monotonic IDs start at one. Compact mode keeps a dense vector of working orders,
an ID-to-index map and an active reservation map. Swap removal changes the
resident slice order, while the simulator retains its independent submission
queue. The maps and vector retain capacity near their active high-water mark.
The scratch file uses 104 bytes per ID up to the greatest staged ID, with a
128 KiB writer. Scattered completions and historical lookups may force seeks
and buffered writes. The file stores final state and the last report for
duplicate validation. It does not store a complete execution journal.

```mermaid
flowchart LR
    Report --> Validate --> Terminal{Terminal}
    Terminal -->|yes, compact| Stage[Stage record at ID offset] --> Ledger
    Terminal -->|otherwise| Ledger
    Ledger -->|success| Commit --> Callback
    Ledger -->|failure| Active[Keep prior active state]
    Lookup --> Resident{Active or latest}
    Resident -->|no| Disk[Read record at ID offset]
```

Active records take precedence over staged bytes. Failed ledger validation
leaves the prior order visible. A corrected terminal report overwrites that
slot before the active record is retired.

## Bounded background writes

Each async replay has one writer thread. The central engine hands off copies
of terminal records. The writer encodes them and updates the same fixed-offset
file used by synchronous mode. The queue, writer and producer share three
buffers of 1,024 records. At 144 bytes per record this reserves 432 KiB, plus
the 128 KiB file buffer, thread, channels and active order storage. This bound
applies to queued history. The working set also depends on peak active orders,
strategy state and chart capture.

```mermaid
flowchart LR
    Engine --> Batch[Fill 1024 records] --> FIFO --> Writer --> File
    Writer --> Pool[Return empty buffer] --> Batch
    Lookup --> Partial[Publish partial batch] --> FIFO
    Finish --> Partial
    Writer --> Reply[Read or flush result] --> Engine
```

After handing off a full buffer the producer waits for a free one if necessary.
A read missing the resident set publishes any partial batch and waits for an
ordered read on the same thread. The final flush also waits for an ordered
reply. Background errors are sticky. A replay can already have issued callbacks
when a write fails, so discard a failed run. Dropping the archive drains queued
work and joins the thread before cleanup. Only an explicit flush can report
deferred errors to the caller. Neither mode guarantees durable storage.

## Reproduce the measurement on Windows

Use Python 3 and a Rust 2024 toolchain. The historical baseline used the
local working tree based on 81e9d8c with
the existing SnapshotBlock clear helper. That helper is unused by this test.

```powershell
python benchmarks/order_retention.py measurements.csv --run
python benchmarks/order_retention.py benchmarks/order_retention_async_windows.csv
cargo test --release
cargo test --manifest-path charting/Cargo.toml --locked
```

The first command creates a new CSV, validates it and plots the results.
The second rechecks the saved data and regenerates its SVG.
The current driver builds four modes with rustc -O, runs separate processes and
rotates which mode runs first over five trials at each concurrency. Supply
`--synchronous PATH` to build the synchronous control from a pre-async checkout.
Otherwise the current synchronous path is used. The earlier three-way comparison reused
the two optimized pre-async controls and compiled the async candidate with
the same compiler settings. Other build activity overlapped some trials. The one-symbol fixture marks a cash portfolio on each EMA
snapshot, submits one or 100 two-lot buys, drains the risk gate, and injects
deterministic reports. Each four orders include one cancellation, one split
fill, one complete fill and one venue rejection. Each 10M run has 12.5M
callbacks. The 100-order fixture has fewer snapshots. Compare storage modes
within each fixture.

Elapsed time includes archive flushing at checkpoints and excludes the final
late-report probes. Live heap tracks requested Rust allocation sizes including
unused capacity. Peak working set uses Windows GetProcessMemoryInfo. Neither
metric represents total system memory including external filesystem cache.
The stress test compares selected ordered callback fields by checksum and
exact integer ledger totals at four checkpoints. The separate chart server
test executes the actual simulator on two 36,000-row synthetic Parquet series
with EMA 20/50. It compares captured fills by symbol, equity curves, indicator
bits, signals, summaries and positions. Summary-only mode checks totals and
positions without capturing charts.


## Earlier two-mode Windows results at 10 million submissions

Intel Core Ultra 9 185H, rustc 1.98.0, optimized builds. Each value is the
median of five runs. All 80 checkpoint rows agreed on the compared outcomes
within their respective workloads.

| Active orders | Storage | Elapsed (s) | Orders/s | Peak working set (MiB) | Live heap (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | Full | 12.153 | 822,865 | 2,821.32 | 3,328.00 |
| 1 | Compact | 14.006 | 713,996 | 4.37 | 0.130 |
| 100 | Full | 8.343 | 1,198,638 | 2,821.35 | 3,328.01 |
| 100 | Compact | 11.110 | 900,125 | 4.44 | 0.178 |

Compact replay used 1.04 GB of temporary disk space at 10 million orders.
Throughput fell 13.2% and 24.9% respectively. The sequential completion
pattern favors buffered writes. Random completion and frequent historical
lookup can cost more. These figures describe the stress fixture only.

[Raw trials](../benchmarks/order_retention_windows.csv)

![Memory, temporary storage and throughput](../benchmarks/order_retention_windows.svg)

## Three-way comparison on Windows

Five trials per configuration, 10 million orders each. All 120 checkpoint
rows agreed on the compared outcomes within each workload. Ranges are the
minimum and maximum elapsed times. Other columns show medians.

| Active | Mode | Seconds | Range (s) | Orders/s | Peak working set (MiB) | Final heap (MiB) |
|---:|---|---:|---|---:|---:|---:|
| 1 | Full | 11.319 | 11.174–11.766 | 883,444 | 2820.74 | 3328.004 |
| 1 | Sync | 13.641 | 13.011–15.898 | 733,081 | 4.37 | 0.130 |
| 1 | Async | 13.039 | 12.468–14.354 | 766,904 | 4.90 | 0.554 |
| 100 | Full | 8.137 | 8.029–10.096 | 1,228,903 | 2821.34 | 3328.011 |
| 100 | Sync | 11.099 | 10.321–13.552 | 901,003 | 4.44 | 0.178 |
| 100 | Async | 10.573 | 9.573–11.655 | 945,785 | 4.97 | 0.602 |

Async beat sync in four of five trials at each concurrency. Median throughput improved 4.61% at one active order and 4.97% at 100. Full history remained fastest. Async trailed it by 13.19% and 23.04% respectively. Keep async opt-in for memory-constrained runs with a spare CPU thread.

Both compact modes used 1.04 GB of temporary disk space per run. These
measurements cover sequential completions on Windows. Performance with
frequent history reads or simultaneous strategies remains unmeasured.

[Raw trials](../benchmarks/order_retention_async_windows.csv)

![Three-way comparison](../benchmarks/order_retention_async_windows.svg)
