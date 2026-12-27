# Desktop app

Open `release/Backtest Engine/Backtest Engine.exe`. It starts the engine and
closes it again with the window. The folder is self-contained and works offline.

| File in `release/Backtest Engine` | Purpose |
|---|---|
| `backtest.toml` | The control panel. Restart the app after a change |
| `data/runs` | [Saved runs](../README.md#saved-runs). Rebuilding the app keeps them |
| `portable-data/engine.log` | Engine log, including every run's settings |
| `resources/backend/backtest_chart_server.exe` | The engine and its dashboard |
| `resources/data` | The 100-instrument dataset |

## When something goes wrong

- If a setting or a data file is wrong, the window shows the reason with
  buttons to open `backtest.toml` and the log.
- If the engine stops later, the app restarts it at the same address. Open
  charts stay on screen and the dashboard reconnects.
- If the dashboard process stops, the window reloads it.
- If the app itself is killed, the engine notices and exits.

## Build on Windows

Install Rust's MSVC toolchain and the Visual Studio C++ Build Tools. Place the
candles in `data/crypto` at the root of the repository, in the structure of
[market_data](../../market_data/README.md), then run:

```powershell
& .\charting\desktop\build-native.ps1
```

This builds the engine for this computer's CPU and packages it with a verified
Electron 45.8.2. Rebuilding keeps the packaged `backtest.toml`, so your
settings survive. Delete that file to get a fresh copy.

## Build on Linux or macOS

```sh
RUSTFLAGS="-C target-cpu=native" cargo build --release --manifest-path charting/Cargo.toml
```

Extract the official Electron 45.8.2 for the platform. In its `resources`
folder (`Electron.app/Contents/Resources` on macOS), put `main.cjs`,
`backend.cjs` and `package.json` in `app`, and the engine in `backend`. Put
`backtest.toml` beside the Electron program and point `data.folder` at the
dataset. These two platforms have not been tested since the gateway was removed.
