# Backtest Engine desktop

The Windows executable is at `release/Backtest Engine/Backtest Engine.exe`.
The packaged folder contains Electron, the native Rust and Go binaries, WebGL
assets, and the 100-symbol Parquet dataset. Open the executable to start the
local backend automatically. Closing the desktop window stops its owned
backend processes. No VM connection is needed.

## Platform architecture

| Component | Windows | Linux / macOS |
|---|---|---|
| Desktop shell | Electron | Electron |
| UI | WebGL 2 | WebGL 2 |
| Rust / Go command transport | AF_UNIX on Winsock | POSIX Unix sockets |
| Arrow transfer | Named pagefile-backed memory mapping | Read-only file mapping |
| Backtest engine | Native Rust | Native Rust |

Windows sends the named mapping and its byte length in the Protobuf reply.
Go opens its read-only view, then sends `ReleaseArrow` on the existing socket
to release Rust's original mapping. Linux uses its RAM-backed transfer
directory on the server. The Linux/macOS file transfer and the Windows mapped
section contain the same Arrow IPC bytes.

## Build on Windows

Install Go, Rust's MSVC toolchain, and Visual Studio C++ Build Tools. Place the
Parquet files under `desktop/data/crypto_1m_2026-09-21_to_2026-12-21`.
The following command builds native optimized binaries and packages the
verified Electron release on D: when run from this workspace.

```powershell
& .\charting\desktop\build-native.ps1
```

## Build on Linux or macOS

Build for the machine's own architecture with Rust, Go, and a native C
compiler (Xcode Command Line Tools on macOS).

```sh
# Repository root
export CARGO_TARGET_DIR="$PWD/charting/desktop/.build/rust-target"
export RUSTFLAGS="-C target-cpu=native"
cargo build --release --manifest-path charting/Cargo.toml
cargo build --release --manifest-path benchmarks/scheduler_benchmark/Cargo.toml
(cd charting/gateway && go build -trimpath -o ../desktop/.build/backtest_gateway .)
```

Obtain the matching official Electron 45.8.2 distribution for the platform
and architecture. Extract it and use its `resources` directory on Linux or
`Electron.app/Contents/Resources` on macOS. Place the three files
`main.cjs`, `backend.cjs`, and `package.json` under `resources/app`. Copy the
three native binaries into `resources/backend`, the charting web directory
into `resources/backend/web`, and the dataset into
`resources/data/crypto_1m_2026-09-21_to_2026-12-21`. The launcher locates the
bundled binaries at runtime and uses the host OS's own IPC and memory APIs.

On the headless Linux server, use the two-process deployment documented in
the parent charting README. That deployment uses the same native gateway
and Rust engine without a desktop shell.

## Reproduce the native Windows benchmarks

```powershell
$env:RENDER_BENCH_PWSH=(Get-Command pwsh).Source
node charting/desktop/benchmark-local.cjs
node charting/benchmarks/dashboard-render.mjs chrome-local
node charting/benchmarks/dashboard-render.mjs electron-local
```

The two dashboard runs use independent native backend instances and the
same WebGL renderer. Results are saved under `charting/benchmarks`.
