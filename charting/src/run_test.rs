use super::*;
use anyhow::Result;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array, UInt64Array};
use parquet::arrow::ArrowWriter;
use std::fs::File;
use std::path::{Path, PathBuf};
use crate::candles::Source;
use crate::control_panel::{FillAt, Margin, OrderStorage, QueueWait, Remainder, Settings};
use crate::data_manager::MarketData;
use crate::replay::Replayed;

/// A folder with two instruments whose EMAs cross often.
struct Fixture { folder: PathBuf }

impl Fixture {
    fn new(name: &str, rows: usize) -> Result<Self> {
        let folder = std::env::temp_dir().join(format!("backtest-{name}-{}-{}", std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()));
        std::fs::create_dir(&folder)?;
        let mut columns = vec![("offset", Arc::new(UInt32Array::from_iter_values((0..rows).map(|i| i as u32 * 60_000))) as ArrayRef)];
        for (name, step) in [("open", 0), ("high", 3), ("low", -1), ("close", 2)] {
            columns.push((name, Arc::new(Int64Array::from_iter_values((0..rows).map(|i| (100 + step + (i % 120) as i64) * 100_000_000)))));
        }
        columns.push(("volume", Arc::new(UInt64Array::from(vec![100_000_000_000; rows]))));
        let mut batch = RecordBatch::try_from_iter(columns)?;
        batch.schema_metadata_mut().insert("bar_interval_ms", "60000".to_string());
        batch.schema_metadata_mut().insert("row_group_bases_ms", "[0]".to_string());
        for symbol in ["A", "B"] {
            let mut writer = ArrowWriter::try_new(File::create_new(folder.join(symbol).with_extension("parquet"))?, batch.schema(), None)?;
            writer.write(&batch)?;
            writer.close()?;
        }
        Ok(Self { folder })
    }

    fn settings(&self) -> Settings {
        let mut settings = Settings::default();
        settings.data.folder = self.folder.clone();
        settings.data.default_symbol = "ALL".into();
        settings.strategy.quantity = 0.1;
        settings.engine.scratch_folder = self.folder.clone();
        settings
    }

    fn data(&self) -> Result<MarketData> {
        let symbols = vec!["A".to_string(), "B".to_string()];
        let open = |name: &String| Source::open(&self.folder.join(name).with_extension("parquet"), (0, i64::MAX));
        let candles = symbols.iter().map(open).collect::<Result<Vec<_>>>()?;
        MarketData::new("Test".into(), symbols, candles)
    }
}

impl Drop for Fixture { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.folder); } }

fn manager(settings: Settings) -> Result<RunManager> {
    let data = DataManager::open(&settings.data)?;
    Ok(RunManager::new(ControlPanel { settings, exit_with_parent: false }, data))
}

fn replay(settings: &Settings, data: MarketData, charge: Option<crate::results::Charge<StoredRun>>, scratch: &Path) -> Staged<Replayed> {
    let panel = ControlPanel { settings: settings.clone(), exit_with_parent: false };
    let plan = panel.plan(RunRequest::default()).at(Stage::Settings)?;
    let recorder = Recorder::new(&data, &plan.sandbox.instrument, sandbox_builder::money_scale(&plan.sandbox).at(Stage::Sandbox)?, charge);
    strategy_manager::run(&plan, data, recorder, scratch)
}

#[test]
fn order_storage_and_queue_settings_never_change_a_result() -> Result<()> {
    let fixture = Fixture::new("storage", 36_000)?;
    let archive = fixture.folder.join("orders.bin");
    let store = ResultStore::new(64 * MIB, Duration::ZERO);
    let run = |settings: &Settings, summary: bool| -> Result<Replayed> {
        let data = fixture.data()?;
        let charge = if summary { None } else {
            let (bytes, spare) = capture_bytes(&data);
            Some(store.reserve(bytes)?.with_spare(spare))
        };
        replay(settings, data, charge, &archive).map_err(|failure| failure.error)
    };
    let base = fixture.settings();
    let original = run(&base, false)?;
    assert!(original.summary.fills > 1024);
    let chart = original.recorder.chart.as_ref().unwrap();
    let mut variants = Vec::new();
    for storage in [OrderStorage::Compact, OrderStorage::Background, OrderStorage::Slots] {
        let mut settings = base.clone();
        settings.engine.order_storage = storage;
        variants.push(settings);
    }
    for (wait, block, queue) in [(QueueWait::Yield, 1, 2), (QueueWait::Adaptive, 7, 4)] {
        let mut settings = base.clone();
        (settings.engine.queue_wait, settings.engine.timestamps_per_block, settings.engine.queue_blocks) = (wait, block, queue);
        variants.push(settings);
    }
    for settings in &variants {
        for summary in [false, true] {
            let other = run(settings, summary)?;
            assert!(!archive.exists());
            assert_eq!(serde_json::to_vec(&original.summary)?, serde_json::to_vec(&other.summary)?);
            assert_eq!(original.positions, other.positions);
            assert_eq!(other.recorder.chart.is_none(), summary);
            let Some(other) = &other.recorder.chart else { continue };
            assert_eq!(chart.equity, other.equity);
            assert_eq!(chart.series.len(), other.series.len());
            for (a, b) in chart.series.iter().zip(&other.series) {
                assert_eq!(a.signals, b.signals);
                assert_eq!(serde_json::to_vec(&a.fills)?, serde_json::to_vec(&b.fills)?);
                for (x, y) in [(&a.fast, &b.fast), (&a.slow, &b.slow)] {
                    assert!(x.iter().map(|f| f.to_bits()).eq(y.iter().map(|f| f.to_bits())));
                }
            }
        }
    }
    Ok(())
}

#[test]
fn stored_runs_are_charged_exactly_and_a_full_budget_stops_the_replay() -> Result<()> {
    let fixture = Fixture::new("budget", 36_000)?;
    let settings = fixture.settings();
    let runs = manager(settings.clone())?;
    let response: serde_json::Value = serde_json::from_slice(&runs.start(RunRequest::default()).map_err(|failure| failure.error)?)?;
    let stored = runs.results.get(response["run_id"].as_str().unwrap()).unwrap();
    let used = stored.allocated_bytes();
    assert_eq!(runs.results.usage(), crate::results::Usage { runs: 1, used, evicted: 0 });

    let data = fixture.data()?;
    let (bytes, spare) = capture_bytes(&data);
    let tight = ResultStore::new(bytes - spare, Duration::ZERO);
    let charge = tight.reserve(bytes - spare)?;
    let failure = replay(&settings, data, Some(charge), Path::new("")).err().unwrap();
    assert_eq!(failure.stage, Stage::Replay);
    assert!(failure.to_string().contains("engine.chart_result_mb"), "{failure}");
    assert_eq!(tight.usage(), crate::results::Usage { runs: 0, used: 0, evicted: 0 });
    Ok(())
}

#[test]
fn failures_name_their_stage() -> Result<()> {
    let fixture = Fixture::new("stages", 200)?;
    let runs = manager(fixture.settings())?;
    let stage = |request| runs.start(request).err().unwrap().stage;
    assert_eq!(stage(RunRequest { fast: Some(90), ..Default::default() }), Stage::Settings);
    assert_eq!(stage(RunRequest { symbol: Some("NOPE".into()), ..Default::default() }), Stage::Data);
    assert_eq!(stage(RunRequest { start_date: "2027-01-01".into(), ..Default::default() }), Stage::Data);
    assert!(runs.start(RunRequest { summary_only: true, ..Default::default() }).is_ok(), "A failed run must free its slot");
    Ok(())
}

#[test]
fn every_kind_of_sandbox_dial_reaches_the_simulation() -> Result<()> {
    let fixture = Fixture::new("dials", 6_000)?;
    let equity = |change: fn(&mut Settings)| -> Result<f64> {
        let mut settings = fixture.settings();
        change(&mut settings);
        let run = replay(&settings, fixture.data()?, None, Path::new("")).map_err(|failure| failure.error)?;
        assert!(run.summary.fills > 0);
        Ok(run.summary.final_equity)
    };
    let base = equity(|_| {})?;
    let changes: [fn(&mut Settings); 8] = [
        |s| s.sandbox.execution.fill_at = FillAt::NextClose,
        |s| s.sandbox.execution.latency_ms = 90_000.0,
        |s| s.sandbox.execution.spread_percent = 0.5,
        |s| s.sandbox.execution.slippage_percent = 0.0,
        |s| s.sandbox.execution.volume_participation_percent = 0.005,
        |s| s.sandbox.account.fee_percent = 0.0,
        |s| s.sandbox.account.starting_cash = 50_000.0,
        |s| { s.sandbox.instrument.price_tick = 0.01; s.sandbox.execution.spread_percent = 0.13; },
    ];
    for (index, change) in changes.into_iter().enumerate() { assert_ne!(equity(change)?, base, "dial {index}"); }
    // These run a different path. Ample cash makes their totals equal to spot trading.
    equity(|s| { s.sandbox.account.margin = Margin::Fixed; s.sandbox.account.initial_margin_percent = 20.0; s.sandbox.account.maintenance_margin_percent = 10.0; })?;
    equity(|s| { s.sandbox.execution.unfilled_market_orders = Remainder::Keep; s.sandbox.account.cash_shortfall = Remainder::Keep; })?;
    Ok(())
}
