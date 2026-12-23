# "BacktestEngine goal — replace AmiBroker signal processing and charting with own Rust/C++/Go software, built step by step"

The user's software currently uses AmiBroker via a data-only DLL and uses AmiBroker charts. Goal (stated 2026-12-17): move signal processing and charting into their own software written in Rust/C++/Go, taking core AmiBroker concepts (data layer, AFL array processing, signal->trade pipeline, scan/exploration, optimization/walk-forward, charting) and improving them. The user has their own ideas to walk through one at a time; build incrementally. D:\BacktestEngine was empty at the start.

Scope clarified 2026-12-17: the software NEVER places orders. It replaces AmiBroker only as the signal-processing / backtesting subpart, plus live-testing views (live signals on charts / forward testing). So there is no order path; the latency that matters is tick -> signal -> screen (frame time, ms), and the real performance goal is backtest/optimization throughput.

**Why:** they want to own the engine and charts instead of depending on AmiBroker.
**How to apply:** discuss each idea's trade-offs before building; keep the design incremental. Open questions not yet answered: what Go vs C++ vs Rust each own, strategy-definition approach (DSL/scripting/compiled), charting target (native vs web), EOD vs intraday vs live, data scale. See [[design-ipc-formats]] and [[rust-simd-cache-checklist]].

