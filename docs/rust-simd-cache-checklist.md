# "User's checklist for RAM->L1->SIMD flow in the Rust candle engine (tiling, 64B alignment, f32, mmap, prefetch streams, NT stores, false sharing, perf counters) plus Windows/precision caveats"

Performance guidelines the user wants applied to the Rust candle engine (given 2026-12-17):

1. Tile into cache-sized row groups: ~1,024–2,048 candles (L1) or ~8,192–16,384 (L2); fuse multiple indicators per chunk so columns stay hot instead of re-reading RAM per pass.
2. 64-byte alignment everywhere: pad column offsets in the binary file to 64B multiples; `#[repr(align(64))]` buffers for zero-copy, split-free SIMD loads.
3. Minimize data width: prices/volumes as `f32` (widen to `f64` in registers if needed); timestamps as `u32` offsets from a chunk header — halves RAM bandwidth.
4. Stream-friendly I/O: double-buffered aligned `read()` into reused buffers, or `mmap` with `MADV_SEQUENTIAL` / `MADV_WILLNEED` / `MADV_HUGEPAGE`.
5. Prefetcher & associativity: ≤ 8–10 active column streams per loop; don't space column buffers at exact power-of-2 offsets (4 KB / 32 KB) to avoid L1 set collisions.
6. Avoid RFO on cold writes: non-temporal stores (`_mm256_stream_ps`) for large write-only outputs not read back soon; normal stores for hot intermediates.
7. Prevent false sharing: independent chunks per worker thread; shared/worker state `#[repr(align(128))]` (covers 64B x86 and 128B Apple Silicon).
8. Profile, don't guess: `perf stat` with `L1-dcache-load-misses`, `LLC-load-misses`, `dTLB-load-misses`.

Caveats to raise when implementing (Claude's notes, not the user's):
- Dev machine is Windows: MADV_* and `perf` are Linux-only. Windows equivalents: `PrefetchVirtualMemory`, `FILE_FLAG_SEQUENTIAL_SCAN`, large pages (needs SeLockMemoryPrivilege); profile with Intel VTune / AMD uProf.
- f32 has ~7 significant digits: fine for most prices, but volume loses integer exactness above 16,777,216, and running sums/cumulative indicators (e.g. EMA, cum volume, equity) should accumulate in f64.
- Arrow buffers are 64B-aligned/padded by default, consistent with item 2. See [[design-ipc-formats]].

**Why:** the user wants the engine designed for memory bandwidth and SIMD from the start.
**How to apply:** follow these when designing storage layout and compute kernels for [[project-amibroker-replacement]]; validate with counters.

