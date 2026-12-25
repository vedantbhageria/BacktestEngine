//! Takes a run request through every stage and keeps chartable results.
//! Each run writes its plan, progress and outcome to the log.

use serde::Serialize;
use std::fmt::Display;
use std::io::Write;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use crate::candles::INTERVAL_NS;
use crate::control_panel::{ControlPanel, RunRequest, SandboxDials};
use crate::data_manager::DataManager;
use crate::recorder::{Recorder, StoredRun, capture_bytes};
use crate::replay::Summary;
use crate::results::{MIB, ResultStore};
use crate::sandbox_builder;
use crate::stage::{At, Stage, Staged};
use crate::strategy_manager;

pub struct RunManager {
    pub panel: ControlPanel,
    pub data: DataManager,
    pub results: Arc<ResultStore<StoredRun>>,
    slots: RunSlots,
    sequence: AtomicU64,
}

#[derive(Serialize)]
struct RunResponse<'a> {
    run_id: Option<&'a str>,
    summary_only: bool,
    positions: &'a [f64],
    symbols: &'a [String],
    fast: usize,
    slow: usize,
    quantity: f64,
    interval_ms: i64,
    first_open_ms: i64,
    last_open_ms: i64,
    total_bars: usize,
    instrument_count: usize,
    slippage_percent: f64,
    compute_ms: f64,
    summary: &'a Summary,
    sandbox: &'a SandboxDials,
}

/// A closed log must never lose a finished run, so failures are ignored.
pub fn log(source: impl Display, stage: impl Display, message: impl Display) {
    let _ = writeln!(std::io::stderr(), "{source} | {stage} | {message}");
}

impl RunManager {
    pub fn new(panel: ControlPanel, data: DataManager) -> Self {
        let engine = &panel.settings.engine;
        let limit = match engine.max_parallel_runs {
            0 => (std::thread::available_parallelism().map_or(2, NonZeroUsize::get) / 2).clamp(2, 4),
            limit => limit,
        };
        let results = ResultStore::new(engine.chart_result_mb * MIB, Duration::from_secs(engine.result_wait_seconds));
        Self { slots: RunSlots { active: Mutex::new(0), available: Condvar::new(), limit }, results, panel, data, sequence: AtomicU64::new(1) }
    }

    /// Run a backtest and return its JSON response.
    pub fn start(&self, request: RunRequest) -> Staged<Vec<u8>> {
        let number = self.sequence.fetch_add(1, Ordering::Relaxed);
        let name = format!("run {number}");
        let result = self.execute(number, &name, request);
        if let Err(failure) = &result { log(&name, format_args!("failed at {}", failure.stage), failure); }
        result
    }

    fn execute(&self, number: u64, name: &str, request: RunRequest) -> Staged<Vec<u8>> {
        let started = Instant::now();
        let elapsed = || started.elapsed().as_secs_f64() * 1000.0;
        let plan = self.panel.plan(request).at(Stage::Settings)?;
        log(name, "plan", serde_json::to_string(&plan).at(Stage::Settings)?);
        let _slot = self.slots.take();

        let data = self.data.load(&plan).at(Stage::Data)?;
        log(name, "data", format_args!("{} instruments, {} bars, {:.1} ms", data.candles.len(), data.total_bars(), elapsed()));
        // Reserve before the recorder allocates its chart buffers.
        let charge = if plan.summary_only { None } else {
            let (bytes, spare) = capture_bytes(&data);
            Some(self.results.reserve(bytes).at(Stage::Results)?.with_spare(spare))
        };
        let money_scale = sandbox_builder::money_scale(&plan.sandbox).at(Stage::Sandbox)?;
        let recorder = Recorder::new(&data, &plan.sandbox.instrument, money_scale, charge);
        let scratch = plan.engine.scratch_folder.join(format!("orders-{}-{number}.bin", std::process::id()));
        let mut run = strategy_manager::run(&plan, data, recorder, &scratch)?;
        let compute_ms = elapsed();
        log(name, "replay", format_args!("{} signals, {} orders, {} rejected, {} fills, final equity {:.2}, {compute_ms:.1} ms",
            run.summary.signals, run.summary.orders, run.summary.rejected_orders, run.summary.fills, run.summary.final_equity));

        let chart = run.recorder.chart.take();
        let unique = SystemTime::now().duration_since(UNIX_EPOCH).at(Stage::Results)?.as_nanos();
        let run_id = format!("{unique}-{number}");
        let source = &run.data.candles[0];
        let response = serde_json::to_vec(&RunResponse {
            run_id: chart.is_some().then_some(run_id.as_str()), summary_only: plan.summary_only,
            positions: &run.positions, symbols: &run.data.symbols,
            fast: plan.strategy.fast, slow: plan.strategy.slow, quantity: plan.strategy.quantity,
            interval_ms: INTERVAL_NS / 1_000_000, first_open_ms: source.first_ms, last_open_ms: source.time_ms(source.rows - 1),
            total_bars: run.data.total_bars(), instrument_count: run.data.symbols.len(),
            slippage_percent: plan.sandbox.execution.slippage_percent, compute_ms, summary: &run.summary, sandbox: &plan.sandbox,
        }).at(Stage::Results)?;
        if let Some(chart) = chart {
            let mut stored = StoredRun { data: run.data, series: chart.series, equity: chart.equity, positions: run.positions, charge: chart.charge };
            let bytes = stored.allocated_bytes();
            stored.charge.settle(bytes).at(Stage::Results)?;
            self.results.insert(run_id, stored, bytes);
            let usage = self.results.usage();
            log(name, "results", format_args!("{} stored, {:.1} of {} MiB used, {} evicted", usage.runs,
                usage.used as f64 / MIB as f64, self.results.limit() / MIB, usage.evicted));
        }
        Ok(response)
    }
}

struct RunSlots { active: Mutex<usize>, available: Condvar, limit: usize }

struct RunSlot<'a>(&'a RunSlots);

impl RunSlots {
    fn take(&self) -> RunSlot<'_> {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        while *active >= self.limit { active = self.available.wait(active).unwrap_or_else(|e| e.into_inner()); }
        *active += 1;
        RunSlot(self)
    }
}

impl Drop for RunSlot<'_> {
    fn drop(&mut self) {
        *self.0.active.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
        self.0.available.notify_one();
    }
}

#[cfg(test)]
#[path = "run_test.rs"]
mod run_test;
