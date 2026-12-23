# "Proposed inter-process data formats — Arrow for bulk columnar history, SBE for live streaming, Protobuf/gRPC for control plane; and why"

Discussed 2026-12-17 (proposal, not yet a final decision):

- Raw C++ structs between processes only work with identical compiler/packing/endianness/header build; fragile as a contract. Go can read raw bytes but can't guarantee C struct layout — so a schema with fixed offsets is needed, not necessarily a "message format".
- SBE = "specified raw structs": fixed offsets, little-endian, zero-copy flyweights, codegen for C++/Go/Rust. Good for small fixed-shape streaming messages (ticks, bar updates, orders, fills, signal events). Weak at var-length data, limited schema evolution, not self-describing.
- Bulk history/indicator arrays -> Apache Arrow, because: columnar layout matches AFL-style array ops (SBE repeating groups are row-wise: reading close strides past o/h/l/v, wastes cache lines, blocks SIMD); Arrow buffers are directly &[f64]/[]float64/double* (true zero-copy into compute); validity bitmaps map to AFL Null; add computed columns without touching others; zero-copy slicing; mmappable IPC files + Parquet; DuckDB/Polars/DataFusion/pandas interop. Putting columns into SBE would just be reinventing Arrow and fight SBE's group/frame limits.
- Control plane (start backtest, configs, strategy defs, results metadata) -> Protobuf/gRPC or FlatBuffers.
- Caveat: a custom header + raw contiguous arrays in shared memory also works if only own processes touch it; Arrow is the standardized version. Arrow Go lib is heavier than arrow-rs/C++ — matters only if Go is on the hot path.

- Transports discussed: shared-memory SPSC ring (~0.1–1 µs spinning, 0 copies, Release/Acquire head/tail on separate 128B lines, one ring per producer, seq numbers for gaps, heartbeat/magic header); domain socket / Windows named pipe (~5–20 µs, byte stream needs length framing; Rust on Windows via `interprocess` crate); NATS (~50–200 µs, port 4222, subjects, JetStream for durability, 1 MB default payload); gRPC (point-to-point HTTP/2, 4 MB default msg, streaming). Same SBE bytes work on any transport, so the transport can be swapped later.
- Since no orders are placed (see [[project-amibroker-replacement]]), sub-µs IPC is not required; the shm ring is optional, only worth it for high tick throughput from a separate feed process.

**Why:** chosen so compute stays zero-copy and columnar while live data keeps lowest latency.
**How to apply:** default to this split unless the user decides otherwise; the open question that decides how much is needed is whether Go touches bar arrays or only orchestrates. Related: [[project-amibroker-replacement]], [[rust-simd-cache-checklist]].

