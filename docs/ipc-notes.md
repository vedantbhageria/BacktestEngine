# IPC notes: domain socket, ring buffer, NATS, gRPC, Redis

## Basics
- One kernel per machine; every process (Go, Rust, C++) runs on it. Each process has its own private
  virtual address space, so an address in one process means nothing in another.
- Processes never share native objects (structs, strings, pointers). They exchange plain bytes in an
  agreed layout (SBE schema for messages, Arrow for column arrays). Talk in offsets, never pointers.
- A name (TCP port, file path, `Local\name`) is only used to find each other once. After that,
  processes hold a handle (a ticket number the kernel maps to the real object).

## Domain socket (named pipe on Windows)
- Address = file path (e.g. `C:\bt\engine.sock`). No port, never on the network, all in RAM.
- Rust `write` → kernel copies bytes from Rust's memory into a kernel-owned buffer → `write` returns
  (Rust does not wait for Go).
- Go `read` (explicit, usually in a loop) → kernel copies bytes into Go's buffer and frees that space.
- 2 copies, a system call on each side.
- Waking: if Go calls `read` on an empty buffer, the kernel saves its thread state, marks it WAITING
  and records it on the socket's wait list (0 CPU). Rust's `write` (run by the kernel) checks that
  list and marks Go READY; the scheduler resumes it exactly where it froze inside `read`.
  Go is only woken because the kernel put it to sleep. If Go wasn't sleeping, data waits in the
  buffer and the next `read` returns immediately.
- Byte stream, not messages: frame each message as `[length][SBE bytes]`.
- ~5–20 µs per message (mostly the wake-up). Simple; disconnects are detected automatically (EOF).

## Shared-memory ring buffer
- Both processes map the same named memory (`Local\bt_ticks`) once; the kernel then steps out.
  Same physical RAM, possibly at different virtual addresses in each process.
- Fixed region, reused forever: header with W (written count) and R (read count) on separate
  128-byte lines, then N slots. Slot = counter mod N.
- Write: put the bytes in slot `W mod N`, THEN increment W (Release). Read: if W > R, read slot
  `R mod N` in place (Acquire), then increment R. Nothing is destroyed; slots are overwritten later.
- Full: W − R = N → wait, or overwrite (reader detects the gap via sequence numbers).
  Empty: W = R.
- No kernel involved, so nobody wakes the reader: it checks W itself (spin = fastest, uses 100% of a
  core; or back off / sleep). Hybrid: spin, then set a "sleeping" flag and wait on an OS event;
  the writer signals the event only if the flag is set.
- 0 copies, ~0.1–1 µs. You handle waiting, crash detection (heartbeat/magic) and the full-ring
  policy yourself. One ring per producer.

## NATS vs gRPC vs Redis

| | NATS | gRPC | Redis |
|---|---|---|---|
| What it is | Message broker / event bus | RPC framework (typed function calls) | In-memory data store (key-value) with a pub/sub feature |
| Server | Separate `nats-server` process, port 4222 | No broker: your own service listens (e.g. 50051) | Separate `redis-server` process, port 6379 |
| Pattern | Pub/sub on subjects with wildcards, request/reply, queue groups | Client calls server methods: unary or streaming | GET/SET data; pub/sub channels; Streams |
| Payload | Opaque bytes (SBE fits) | Protobuf by default (bytes field possible) | Opaque bytes / strings |
| Per-message limit | 1 MB default (configurable) | 4 MB default (configurable); streaming for more | 512 MB per value (but big values block the server) |
| Persistence | JetStream (replay, at-least-once) | None (point-to-point calls) | Pub/sub: none (fire-and-forget); Streams: persisted |
| Best for | Event fan-out: signals, bar updates, status | Commands / typed APIs between known services | Shared state and caching; pub/sub as a side feature |
| Latency (localhost) | ~50–200 µs | ~50–200 µs | ~50–200 µs |

- All three use TCP ports by default. Bind to `127.0.0.1` to keep them local.
- None of them is for bulk history: use memory-mapped Arrow and send only a handle/path.

## Current plan for this project (no orders, single machine)
- Hot compute stays inside the Rust engine process (no messaging).
- Live events (bars, signals): shared-memory broadcast ring or domain socket, SBE payloads;
  NATS if fan-out to many services or multi-machine is needed.
- Commands Go ↔ Rust: domain socket / named pipe, or NATS request/reply.
- Bulk history and backtest outputs: memory-mapped Arrow.
- Transport can be swapped later because the SBE bytes stay the same.
