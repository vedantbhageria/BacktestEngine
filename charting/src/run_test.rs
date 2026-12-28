use super::*;
use anyhow::Result;
use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMillisecondType;
use arrow_array::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::File;
use std::io::Read;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::account_history::AccountHistory;
use market_data::{Kind, SCALE};
use market_data::candles::{Candle, INTERVAL_MS, Source};
use crate::chart_pages::{self, PageRequest};
use crate::control_panel::{FillAt, Margin, OrderStorage, QueueWait, Remainder, Settings};
use crate::data_manager::MarketData;
use crate::replay::Replayed;

/// A folder with two instruments whose EMAs cross often, at different times.
struct Fixture { folder: PathBuf }

impl Fixture {
    fn new(name: &str, rows: usize) -> Result<Self> {
        let folder = std::env::temp_dir().join(format!("backtest-{name}-{}-{}", std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()));
        std::fs::create_dir(&folder)?;
        for (symbol, price, cycle) in [("A", 100, 120), ("B", 200, 90)] {
            let candles = (0..rows as i64).map(|row| {
                let price = |step: i64| (price + step + row % cycle) * SCALE;
                Candle { open_ms: row * INTERVAL_MS, prices: [price(0), price(3), price(-1), price(2)], volume: 100_000_000_000 }
            }).collect::<Vec<_>>();
            market_data::candles::write(&folder, symbol, "test", &candles)?;
        }
        Ok(Self { folder })
    }

    fn settings(&self) -> Settings {
        let mut settings = Settings::default();
        settings.data.folder = self.folder.clone();
        settings.data.runs_folder = self.folder.join("runs");
        settings.data.default_symbol = "ALL".into();
        settings.strategy.quantity = 0.1;
        settings.engine.scratch_folder = self.folder.clone();
        settings
    }

    fn data(&self) -> Result<MarketData> {
        let symbols = vec!["A".to_string(), "B".to_string()];
        let files = Kind::Candles.instruments(&self.folder)?;
        let candles = symbols.iter().map(|name| Source::open(&files[name], (0, i64::MAX))).collect::<Result<Vec<_>>>()?;
        MarketData::new("Test".into(), symbols, candles)
    }
}

impl Drop for Fixture { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.folder); } }

fn manager(settings: Settings) -> Result<RunManager> {
    let data = DataManager::open(&settings.data)?;
    Ok(RunManager::new(ControlPanel { settings, exit_with_parent: false }, data))
}

fn start(runs: &RunManager) -> Result<Value> {
    Ok(serde_json::from_slice(&runs.start(RunRequest::default()).map_err(|failure| failure.error)?)?)
}

fn replay(settings: &Settings, data: MarketData, charge: Option<crate::results::Charge<StoredRun>>, scratch: &Path) -> Staged<Replayed> {
    let panel = ControlPanel { settings: settings.clone(), exit_with_parent: false };
    let plan = panel.plan(RunRequest::default()).at(Stage::Settings)?;
    let recorder = Recorder::new(&data, &plan.sandbox, sandbox_builder::money_scale(&plan.sandbox).at(Stage::Sandbox)?, charge);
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
    for fill_at in [FillAt::NextOpen, FillAt::SameClose] {
        let mut base = fixture.settings();
        base.sandbox.execution.fill_at = fill_at;
        let original = run(&base, false)?;
        assert!(original.summary.fills > 1024);
        let chart = original.recorder.chart.as_ref().unwrap();
        let mut variants = Vec::new();
        let mut slots = base.clone();
        slots.engine.order_storage = OrderStorage::Slots;
        variants.push(slots);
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
                assert_eq!(chart.account, other.account);
                assert_eq!(chart.series.len(), other.series.len());
                for (a, b) in chart.series.iter().zip(&other.series) {
                    assert_eq!(a.signals, b.signals);
                    for (x, y) in [(&a.fast, &b.fast), (&a.slow, &b.slow)] {
                        assert!(x.iter().map(|f| f.to_bits()).eq(y.iter().map(|f| f.to_bits())));
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn every_fill_has_the_candle_and_price_its_setting_names() -> Result<()> {
    let run = |settings: Settings| -> Result<(RunManager, crate::results::Pinned<StoredRun>, String)> {
        let runs = manager(settings)?;
        let id = start(&runs)?["run_id"].as_str().unwrap().to_owned();
        let stored = runs.results.get(&id).unwrap();
        Ok((runs, stored, id))
    };
    // End the data right after a signal, so the last candle sends an order.
    let probe = Fixture::new("probe", 6_000)?;
    let rows = run(probe.settings())?.1.series[0].signals.iter().rposition(|&signal| signal != 0).unwrap() + 1;
    let fixture = Fixture::new("fills", rows)?;
    for (fill_at, wait, at_close) in [(FillAt::NextOpen, 1, false), (FillAt::NextClose, 1, true), (FillAt::SameClose, 0, true)] {
        let mut settings = fixture.settings();
        settings.sandbox.execution.fill_at = fill_at;
        let (runs, stored, id) = run(settings)?;
        let (bars, fills) = (stored.data.candles[0].page(0, rows)?, &stored.account.fills[0]);
        // Nothing can be sold before the first purchase.
        let signals = stored.series[0].signals.iter().enumerate().filter(|&(_, &signal)| signal != 0).skip_while(|&(_, &signal)| signal < 0).collect::<Vec<_>>();
        assert!(signals.len() > 50);
        assert_eq!(fills.len(), signals.len() - wait, "{fill_at:?}");
        for (fill, &(row, &signal)) in fills.iter().zip(&signals) {
            let candle = &bars[row + wait];
            let (time, price) = if at_close { (candle.timestamp_ns, candle.close) } else { (candle.timestamp_ns - market_data::candles::INTERVAL_NS, candle.open) };
            assert_eq!((fill.time, fill.buy, fill.candle as usize), (time / 1_000_000, signal > 0, row + wait));
            // Half the 0.1% spread, then 0.05% slippage.
            let worse = if signal > 0 { 1.0005 * 1.0005 } else { 0.9995 * 0.9995 };
            assert!((fill.price - price * worse).abs() < 1e-7, "{fill_at:?} {row}: {} {price}", fill.price);
        }
        let page = |offset, rows| -> Result<serde_json::Value> {
            let page = chart_pages::build(&runs.results, &PageRequest { run_id: id.clone(), symbol: "A".into(), days: 7, offset, rows })?;
            let schema = arrow_ipc::reader::FileReader::try_new(std::io::Cursor::new(page), None)?.schema();
            Ok(serde_json::from_str(&schema.metadata()["chart"])?)
        };
        let mut drawn = 0;
        for offset in (0..rows).step_by(1024) {
            let chart = page(offset, 1024)?;
            assert_eq!(chart["overview"]["fill_count"], fills.len());
            drawn += chart["fills"].as_array().unwrap().len();
        }
        assert_eq!(drawn, fills.len());
        // Each fill belongs to its own candle, also at the edge of a page.
        for (fill, &(row, _)) in fills.iter().zip(&signals) {
            assert_eq!(page(row + wait, 1)?["fills"], serde_json::json!([fill]), "{fill_at:?} {row}");
        }
    }
    Ok(())
}

#[test]
fn stored_runs_are_charged_exactly_and_a_full_budget_stops_the_replay() -> Result<()> {
    let fixture = Fixture::new("budget", 36_000)?;
    let settings = fixture.settings();
    let runs = manager(settings.clone())?;
    let stored = runs.results.get(start(&runs)?["run_id"].as_str().unwrap()).unwrap();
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
fn the_account_is_right_at_every_candle_and_the_same_from_disk() -> Result<()> {
    let probe = Fixture::new("account-probe", 6_000)?;
    let runs = manager(probe.settings())?;
    let stored = runs.results.get(start(&runs)?["run_id"].as_str().unwrap()).unwrap();
    // End right after a signal, so that same_close fills in the last candle.
    let rows = stored.series[0].signals.iter().rposition(|&signal| signal != 0).unwrap() + 1;
    let fixture = Fixture::new("account", rows)?;
    let kept: fn(&mut Settings) = |s| {
        (s.sandbox.execution.unfilled_market_orders, s.sandbox.execution.volume_participation_percent) = (Remainder::Keep, 0.003);
    };
    let changes: [(&str, fn(&mut Settings)); 4] = [
        // 0.29 / 0.01 comes out just below 29, so lots must be rounded.
        ("whole", |s| (s.sandbox.instrument.quantity_lot, s.strategy.quantity) = (0.01, 0.29)), ("partial fills over several candles", kept),
        ("late", |s| if s.sandbox.execution.fill_at != FillAt::SameClose { s.sandbox.execution.latency_ms = 90_000.0; }),
        ("margin", |s| (s.sandbox.account.margin, s.sandbox.account.initial_margin_percent, s.sandbox.account.maintenance_margin_percent) = (Margin::Fixed, 20.0, 10.0)),
    ];
    for fill_at in [FillAt::NextOpen, FillAt::NextClose, FillAt::SameClose] {
        for (name, change) in changes {
            let case = format!("{fill_at:?}, {name}");
            let mut settings = fixture.settings();
            settings.sandbox.execution.fill_at = fill_at;
            change(&mut settings);
            let runs = manager(settings.clone())?;
            let response = start(&runs)?;
            let id = response["run_id"].as_str().unwrap();
            let run = runs.results.get(id).unwrap();
            let (account, summary) = (&run.account, &response["summary"]);
            let closes = run.data.candles.iter().map(|source| Ok(source.page(0, rows)?.iter().map(|bar| bar.close).collect::<Vec<_>>())).collect::<Result<Vec<_>>>()?;
            assert!(account.fills.iter().all(|fills| fills.len() > 50), "{case}");
            assert_eq!(name.starts_with("partial"), account.fills[0].windows(2).any(|pair| pair[0].order_id == pair[1].order_id), "{case}");

            // Add up every purchase, sale and fee without the engine's account.
            let (mut flow, mut held, mut next) = (settings.sandbox.account.starting_cash, [0.0; 2], [0; 2]);
            for row in 0..rows {
                for slot in 0..2 {
                    while let Some(fill) = account.fills[slot].get(next[slot]).filter(|fill| fill.candle as usize == row) {
                        let sign = if fill.buy { 1.0 } else { -1.0 };
                        flow -= fill.price * fill.quantity * (sign + 0.001);
                        held[slot] += sign * fill.quantity;
                        next[slot] += 1;
                    }
                    assert!((account.quantity(slot, row) - held[slot]).abs() < 1e-9, "{case} {row}");
                }
                let value = held[0] * closes[0][row] + held[1] * closes[1][row];
                assert!((account.equity[row] - flow - value).abs() < 1e-5, "{case} {row}: {} {}", account.equity[row], flow + value);
                // On margin, cash only changes when a position closes.
                if name != "margin" || value.abs() < 1e-6 { assert!((account.cash[row] - flow).abs() < 1e-5, "{case} {row}"); }
            }
            assert_eq!(next, [account.fills[0].len(), account.fills[1].len()], "{case}");
            // The last candle agrees with the totals of the run.
            assert_eq!((account.equity[rows - 1], account.cash[rows - 1]), (summary["final_equity"].as_f64().unwrap(), summary["cash"].as_f64().unwrap()), "{case}");
            assert_eq!([account.quantity(0, rows - 1), account.quantity(1, rows - 1)], run.positions[..], "{case}");
            if fill_at == FillAt::SameClose { assert_eq!(account.fills[0].last().unwrap().candle as usize, rows - 1, "{case}"); }

            // A new engine only has the files. It must give the same answers.
            let later = manager(settings)?;
            assert!(later.results.get(id).is_none());
            assert_eq!(later.saved.load(id)?.account, *account, "{case}");
            let around_fills = account.fills[1].iter().step_by(9).flat_map(|fill| [fill.candle as usize - 1, fill.candle as usize]);
            for candle in around_fills.chain([0, rows - 1]) {
                let moment = runs.account_at(id, candle)?;
                assert_eq!(serde_json::to_string(&moment)?, serde_json::to_string(&later.account_at(id, candle)?)?, "{case} {candle}");
                assert_eq!((moment.equity, moment.cash, moment.unpriced), (account.equity[candle], account.cash[candle], None));
                let holds = (0..2).filter(|&slot| account.quantity(slot, candle) != 0.0).collect::<Vec<_>>();
                assert_eq!(moment.holdings.iter().map(|holding| holding.symbol.as_str()).collect::<Vec<_>>(), holds.iter().map(|&slot| ["A", "B"][slot]).collect::<Vec<_>>());
                for (holding, slot) in moment.holdings.iter().zip(holds) {
                    assert_eq!((holding.quantity, holding.value), (account.quantity(slot, candle), Some(account.quantity(slot, candle) * closes[slot][candle])));
                }
            }
            for runs in [&runs, &later] { assert!(runs.account_at(id, rows).is_err() && runs.account_at(id, usize::MAX).is_err()); }
        }
    }
    Ok(())
}

#[test]
fn an_equity_curve_keeps_its_ends_highs_and_lows() {
    let mut account = AccountHistory::new(0, 0, 1.0);
    account.equity = (0..10_000).map(|row| f64::from(row * 7_919 % 10_007)).collect(); // jumps up and down
    for candles in [0..10_000, 500..10_000, 9_990..10_000, 9_999..10_000] {
        let (values, curve) = (&account.equity[candles.clone()], account.curve(candles));
        assert!(curve.len() <= 514 && curve.is_sorted_by_key(|point| point.0) && curve.iter().all(|&(row, value)| values[row] == value));
        assert_eq!((curve[0].0, curve[curve.len() - 1].0), (0, values.len() - 1));
        let limits = |values: &mut dyn Iterator<Item = f64>| values.fold((f64::MAX, f64::MIN), |(low, high), value| (low.min(value), high.max(value)));
        assert_eq!(limits(&mut curve.iter().map(|point| point.1)), limits(&mut values.iter().copied()));
    }
}

#[test]
fn saved_runs_are_listed_reopened_and_never_doubled() -> Result<()> {
    let fixture = Fixture::new("saved", 3_000)?;
    let settings = fixture.settings();
    let runs = manager(settings.clone())?;
    assert_eq!(runs.saved.list()?["runs"], serde_json::json!([]));
    let first = start(&runs)?;
    let id = first["run_id"].as_str().unwrap();
    let folder = settings.data.runs_folder.join(id);
    let long_ago = UNIX_EPOCH + Duration::from_secs(1_000_000);
    File::options().write(true).open(folder.join("account.parquet"))?.set_modified(long_ago)?;
    assert_eq!(runs.saved.list()?["runs"][0]["saved_ms"], 1_000_000_000);

    // An equal run has the same name, on disk and in memory.
    let again = start(&runs)?;
    assert_eq!((&again["run_id"], &again["save_error"]), (&first["run_id"], &Value::Null));
    assert_eq!(runs.results.usage().runs, 1);
    let list = runs.saved.list()?;
    assert_eq!((list["runs"].as_array().unwrap().len(), &list["unreadable"], &list["folder"]), (1, &0.into(), &serde_json::to_value(&settings.data.runs_folder)?));
    let line = &list["runs"][0];
    assert!(line["saved_ms"].as_u64().unwrap() > 1_000_000_000);
    assert_eq!((&line["run_id"], &line["symbol"], &line["instrument_count"], &line["strategy"], &line["fill_at"], &line["final_equity"]),
        (&first["run_id"], &"A".into(), &2.into(), &"ema_crossover".into(), &"next_open".into(), &first["summary"]["final_equity"]));
    let size = |name| std::fs::metadata(folder.join(name)).map(|file| file.len());
    assert_eq!(list["bytes"], size("fills.parquet")? + size("account.parquet")?);

    // Other programs read these files, so their columns must stay as they are.
    let read = |name| Ok::<_, anyhow::Error>(ParquetRecordBatchReaderBuilder::try_new(File::open(folder.join(name))?)?.build()?.next().unwrap()?);
    let columns = |batch: &RecordBatch| batch.schema().fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect::<Vec<_>>().join(", ");
    let (fills, candles) = (read("fills.parquet")?, read("account.parquet")?);
    let time = "Timestamp(ms, \"UTC\")";
    assert_eq!(columns(&fills), format!("symbol Utf8, candle_time {time}, time {time}, side Utf8, price Float64, quantity Float64, order_id UInt64"));
    assert_eq!(columns(&candles), format!("candle_time {time}, equity Float64, cash Float64"));
    let fill = runs.results.get(id).unwrap().account.fills[0][0];
    let times = |batch: &RecordBatch, name| batch.column_by_name(name).unwrap().as_primitive::<TimestampMillisecondType>().values().to_vec();
    assert_eq!((times(&candles, "candle_time")[77], times(&fills, "candle_time")[0], times(&fills, "time")[0]), (77 * 60_000, i64::from(fill.candle) * 60_000, fill.time));
    assert_eq!((fills["symbol"].as_string::<i32>().value(0), fills["side"].as_string::<i32>().value(0)), ("A", "buy"));

    // Any other setting, or another candle file, makes it another run.
    let mut other = settings.clone();
    other.sandbox.account.fee_percent = 0.2;
    assert_ne!(start(&manager(other)?)?["run_id"], first["run_id"]);
    let candles = Kind::Candles.file(&fixture.folder, "A", 0)?;
    let written = std::fs::metadata(&candles)?.modified()?;
    File::options().write(true).open(&candles)?.set_modified(written + Duration::from_secs(1))?;
    assert_ne!(start(&manager(settings.clone())?)?["run_id"], first["run_id"]);
    let names = || Ok::<_, anyhow::Error>(runs.saved.list()?["runs"].as_array().unwrap().iter().map(|run| run["run_id"].as_str().unwrap().to_owned()).collect::<Vec<_>>());
    let saved = names()?;
    assert_eq!(saved.len(), 3);
    for (minutes, name) in saved.iter().enumerate() {
        let file = File::options().write(true).open(settings.data.runs_folder.join(name).join("account.parquet"))?;
        file.set_modified(SystemTime::now() + Duration::from_secs(60 * (minutes as u64 + 1)))?;
        assert_eq!(&names()?[0], name); // the latest comes first
    }

    // The quantities of the first run remain. Only A has lost its price.
    let candle = runs.saved.load(id)?.account.equity.len() - 1;
    let held = (0..=candle).rev().find(|&candle| runs.account_at(id, candle).unwrap().holdings.len() == 2).unwrap();
    for runs in [&runs, &manager(settings.clone())?] {
        let moment = runs.account_at(id, held)?;
        assert!(moment.holdings[0].value.is_none() && moment.holdings[1].value.is_some() && moment.holdings[0].quantity > 0.0);
        assert!(moment.unpriced.unwrap().starts_with("A: "));
    }

    // Reopened, a run has everything from its first response. The curve comes
    // along only when the charts are gone.
    let mut expected = first.clone();
    for name in ["compute_ms", "wait_ms", "save_error"] { expected.as_object_mut().unwrap().remove(name); }
    expected["curve"] = Value::Null;
    assert_eq!(runs.reopen(id)?, expected);
    let mut reopened = manager(settings)?.reopen(id)?;
    let curve = reopened["curve"].take();
    assert_eq!(reopened, expected);
    let curve = curve.as_array().unwrap();
    let ends = [&curve[0], &curve[curve.len() - 1]];
    assert_eq!(ends[0], &serde_json::json!([0, first["summary"]["initial_equity"]]));
    assert_eq!(ends[1], &serde_json::json!([2_999, first["summary"]["final_equity"]]));
    Ok(())
}

#[test]
fn an_incomplete_or_impossible_save_never_costs_a_run() -> Result<()> {
    let fixture = Fixture::new("damage", 3_000)?;
    let settings = fixture.settings();
    let runs = manager(settings.clone())?;
    let first = start(&runs)?;
    let id = first["run_id"].as_str().unwrap();
    let account = runs.results.get(id).unwrap();
    let folder = settings.data.runs_folder.join(id);
    for (name, listed) in [("account.parquet", 0), ("fills.parquet", 1)] {
        let path = folder.join(name);
        let whole = std::fs::read(&path)?;
        for kept in [0, 4, whole.len() / 2, whole.len() - 1] {
            // As if the app had stopped while writing this file.
            std::fs::write(&path, &whole[..kept])?;
            let later = manager(settings.clone())?;
            let list = later.saved.list()?;
            assert_eq!((list["runs"].as_array().unwrap().len(), &list["unreadable"]), (listed, &(1 - listed).into()), "{name} {kept}");
            let error = format!("{:#}", later.account_at(id, 5).unwrap_err());
            assert!(error.contains(name), "{error}");
            // The run in memory still answers, and running it again repairs the files.
            assert!(runs.account_at(id, 5).is_ok());
            assert_eq!(start(&later)?["save_error"], Value::Null);
            assert_eq!(manager(settings.clone())?.saved.load(id)?.account, account.account);
            assert_eq!(std::fs::read(&path)?, whole);
        }
    }
    // The account file comes last, so a save that fails before it is not listed.
    std::fs::remove_file(folder.join("account.parquet"))?;
    std::fs::remove_file(folder.join("fills.parquet"))?;
    std::fs::create_dir(folder.join("fills.parquet"))?;
    assert!(start(&runs)?["save_error"].as_str().unwrap().contains("fills.parquet"));
    assert_eq!(runs.saved.list()?["runs"], serde_json::json!([]));
    std::fs::remove_dir(folder.join("fills.parquet"))?;
    assert_eq!(start(&runs)?["save_error"], Value::Null);

    std::fs::create_dir(settings.data.runs_folder.join("notes"))?;
    std::fs::write(settings.data.runs_folder.join("notes.txt"), "mine")?;
    let list = runs.saved.list()?;
    assert_eq!((list["runs"].as_array().unwrap().len(), &list["unreadable"]), (1, &1.into()));

    // An id can never leave the folder.
    std::fs::rename(&folder, fixture.folder.join("outside"))?;
    let later = manager(settings.clone())?;
    let absolute = fixture.folder.join("outside").to_string_lossy().into_owned();
    for id in ["", ".", "..", "../outside", "..\\outside", "outside", absolute.as_str(), id] {
        let error = later.account_at(id, 5).unwrap_err().to_string();
        assert!(error.contains("Run the strategy again"), "{id}: {error}");
        assert!(later.reopen(id).is_err());
    }

    // The folder cannot be made, because a file has its name.
    let mut blocked = settings.clone();
    blocked.data.runs_folder = Kind::Candles.file(&fixture.folder, "A", 0)?;
    let blocked = manager(blocked)?;
    let response = start(&blocked)?;
    assert!(response["save_error"].as_str().unwrap().contains("1970-01.parquet"), "{response}");
    assert_eq!((&response["run_id"], &response["summary"]), (&first["run_id"], &first["summary"]));
    assert!(blocked.account_at(id, 5).is_ok());

    // Empty turns saving off. Runs in memory still answer.
    let mut off = settings;
    off.data.runs_folder = PathBuf::new();
    let off = manager(off)?;
    assert_eq!(start(&off)?["save_error"], Value::Null);
    assert!(off.account_at(id, 5).is_ok() && off.reopen(id).is_err());
    assert_eq!(off.saved.list()?, serde_json::json!({ "folder": null, "bytes": 0, "unreadable": 0, "runs": [] }));

    // Summary only keeps no history.
    let summary: Value = serde_json::from_slice(&later.start(RunRequest { summary_only: true, ..Default::default() }).map_err(|failure| failure.error)?)?;
    assert_eq!((&summary["run_id"], &summary["save_error"]), (&Value::Null, &Value::Null));
    assert_eq!(later.saved.list()?["runs"], serde_json::json!([]));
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

/// One request on its own connection: the status and the body.
fn ask(address: SocketAddr, request: &str) -> (u16, Vec<u8>) {
    let mut connection = TcpStream::connect(address).unwrap();
    connection.write_all(format!("{request} HTTP/1.1\r\nX-Backtest-Request: run\r\nConnection: close\r\n\r\n").as_bytes()).unwrap();
    let mut reply = Vec::new();
    connection.read_to_end(&mut reply).unwrap();
    let head = reply.windows(4).position(|bytes| bytes == b"\r\n\r\n").unwrap();
    (std::str::from_utf8(&reply[9..12]).unwrap().parse().unwrap(), reply.split_off(head + 4))
}

#[test]
fn waiting_runs_leave_the_server_free_and_all_finish() -> Result<()> {
    let fixture = Fixture::new("waiting", 2_000)?;
    let mut settings = fixture.settings();
    settings.engine.max_parallel_runs = 2;
    let runs = Arc::new(manager(settings)?);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    std::thread::spawn({ let runs = runs.clone(); move || crate::server::serve(runs, &listener) });
    let run = |address| { let (status, body) = ask(address, "POST /api/backtest"); (status, serde_json::from_slice::<Value>(&body).unwrap()) };
    let first = run(address).1;
    let chart = format!("GET /api/chart?symbol=A&run_id={}", first["run_id"].as_str().unwrap());
    let waiting = || { let line = runs.slots.lock(); (line.active, (line.end - line.next) as usize) };
    let reach = |goal| { let began = Instant::now(); while waiting() != goal { assert!(began.elapsed() < Duration::from_secs(60), "{:?}", waiting()); std::thread::sleep(Duration::from_millis(1)); } };

    let slots = [runs.slots.take()?, runs.slots.take()?];
    std::thread::scope(|scope| {
        // These leave without waiting for their answer.
        for _ in 0..4 { TcpStream::connect(address).unwrap().write_all(b"POST /api/backtest HTTP/1.1\r\nX-Backtest-Request: run\r\n\r\n").unwrap(); }
        let others = (4..MAX_WAITING_RUNS).map(|_| scope.spawn(|| run(address))).collect::<Vec<_>>();
        reach((2, MAX_WAITING_RUNS));
        let (status, refusal) = run(address);
        assert_eq!((status, &refusal["stage"]), (503, &"queue".into()));
        assert!(refusal["error"].as_str().unwrap().contains("not started"), "{refusal}");
        for request in ["GET /api/symbols", "GET /api/settings", "GET /", &chart] { assert_eq!(ask(address, request).0, 200, "{request}"); }
        std::thread::sleep(Duration::from_millis(100));
        drop(slots);
        for other in others {
            let (status, answer) = other.join().unwrap();
            assert_eq!((status, &answer["summary"], &answer["run_id"]), (200, &first["summary"], &first["run_id"]));
            assert!(answer["wait_ms"].as_f64().unwrap() >= 100.0);
        }
    });
    reach((0, 0));
    assert!(run(address).1["wait_ms"].as_f64().unwrap() < 100.0);
    Ok(())
}

#[test]
fn runs_start_in_the_order_they_came() {
    let slots = RunSlots { line: Mutex::default(), moved: Condvar::new(), limit: 1 };
    let (first, order) = (slots.take().unwrap(), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        for number in 0..20 {
            let (slots, order) = (&slots, &order);
            scope.spawn(move || { let _slot = slots.take().unwrap(); order.lock().unwrap().push(number); });
            while slots.lock().end != number + 2 { std::thread::yield_now(); }
        }
        drop(first);
    });
    assert!(order.into_inner().unwrap().into_iter().eq(0..20));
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
    let changes: [fn(&mut Settings); 9] = [
        |s| s.sandbox.execution.fill_at = FillAt::NextClose,
        |s| s.sandbox.execution.fill_at = FillAt::SameClose,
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

#[test]
fn risk_limits_block_orders_and_are_counted() -> Result<()> {
    let fixture = Fixture::new("risk", 12_000)?;
    let archive = fixture.folder.join("orders.bin");
    let run = |settings: &Settings| replay(settings, fixture.data()?, None, &archive).map(|run| run.summary).map_err(|failure| failure.error);
    let unlimited = run(&fixture.settings())?;
    assert_eq!(unlimited.risk_rejections, 0);
    // Prices repeat, so every purchase is worth about the same and a size limit
    // stops all of them. The daily loss lets the first ones of each day through.
    let limits: [(fn(&mut Settings), bool); 3] = [
        (|s| s.sandbox.risk.max_order_value = 10.0, false),
        (|s| s.sandbox.risk.max_position_value = 10.0, false),
        (|s| s.sandbox.risk.max_daily_loss_percent = 0.01, true),
    ];
    for (index, (limit, some_pass)) in limits.into_iter().enumerate() {
        let mut settings = fixture.settings();
        limit(&mut settings);
        let limited = run(&settings)?;
        assert!((1..=limited.rejected_orders).contains(&limited.risk_rejections), "limit {index}: {limited:?}");
        assert_eq!((limited.fills > 0, limited.fills < unlimited.fills), (some_pass, true), "limit {index}: {limited:?}");
        settings.engine.order_storage = OrderStorage::Slots;
        assert_eq!(serde_json::to_vec(&run(&settings)?)?, serde_json::to_vec(&limited)?);
    }
    Ok(())
}

#[test]
fn candles_recorded_live_give_the_same_backtest() -> Result<()> {
    use live_data::{Hub, LiveEvent, RecorderSettings, SCALE, WhenFull};
    let fixture = Fixture::new("live", 12_000)?;
    let data = fixture.data()?;
    let instruments = data.instruments();
    let mut hub = Hub::new(&data.registry()?);
    let logs = fixture.folder.join("live");
    let settings = RecorderSettings { convert: false, ..Default::default() };
    let recorder = live_data::Recorder::start(&logs, &data.registry()?, hub.queue("recorder", 64, WhenFull::Wait).unwrap(), settings)?;
    let pages = data.candles.iter().map(|source| source.page(0, source.rows)).collect::<Result<Vec<_>>>()?;
    let whole = |value: f64| (value * SCALE as f64).round() as i64;
    for row in 0..data.rows() {
        let minute = instruments.iter().zip(&pages).map(|(&instrument, bars)| {
            let bar = bars[row];
            LiveEvent::candle(instrument, bar.timestamp_ns - market_data::candles::INTERVAL_NS, bar.timestamp_ns,
                [bar.open, bar.high, bar.low, bar.close].map(whole), whole(bar.volume) as u64)
        }).collect::<Vec<_>>();
        hub.publish(&minute)?;
    }
    drop(hub);
    let recording = recorder.finish()?;
    assert_eq!((recording.logs.len(), recording.status.lost), (9, 0));
    live_data::convert(&recording.logs, &fixture.folder.join("joined"))?;

    let mut settings = fixture.settings();
    let run = |settings: &Settings, data| replay(settings, data, None, Path::new("")).map_err(|failure| failure.error);
    let original = run(&settings, data)?;
    settings.data.folder = fixture.folder.join("joined/Test");
    let panel = ControlPanel { settings: settings.clone(), exit_with_parent: false };
    let recorded = DataManager::open(&settings.data)?.load(&panel.plan(RunRequest::default())?)?;
    assert_eq!((recorded.symbols.len(), recorded.rows()), (2, 12_000));
    let replayed = run(&settings, recorded)?;
    assert!(original.summary.fills > 0);
    assert_eq!(serde_json::to_vec(&original.summary)?, serde_json::to_vec(&replayed.summary)?);
    Ok(())
}

#[test]
fn eight_hundred_recorded_instruments_run_together() -> Result<()> {
    use live_data::{Hub, LiveEvent, RecorderSettings, SCALE, WhenFull};
    let fixture = Fixture::new("live-800", 2)?;
    let symbols = (0..800).map(|index| format!("S{index:03}")).collect::<Vec<_>>();
    let market = backtest_engine::market::MarketDefinition::new("Test", symbols)?;
    let registry = backtest_engine::market::MarketRegistry::new(vec![market])?;
    let mut hub = Hub::new(&registry);
    let inbox = hub.queue("recorder", 1 << 12, WhenFull::Wait).unwrap();
    let recorder = live_data::Recorder::start(&fixture.folder.join("live"), &registry, inbox, RecorderSettings::default())?;
    for minute in 0..600 {
        let price = (100 + minute % 120) * SCALE;
        let start = minute * market_data::candles::INTERVAL_NS;
        let candles = (0..800).map(|slot| LiveEvent::candle(backtest_engine::market::InstrumentId::new(0, slot), start, start + market_data::candles::INTERVAL_NS,
            [price, price + 3 * SCALE, price - SCALE, price + 2 * SCALE], 1000 * SCALE as u64)).collect::<Vec<_>>();
        hub.publish(&candles)?;
    }
    drop(hub);
    let recording = recorder.finish()?;
    let mut settings = fixture.settings();
    settings.data.folder = recording.parquet[0].0.join("Test");
    let panel = ControlPanel { settings: settings.clone(), exit_with_parent: false };
    let data = DataManager::open(&settings.data)?.load(&panel.plan(RunRequest::default())?)?;
    assert_eq!((data.symbols.len(), data.rows()), (800, 600));
    let run = replay(&settings, data, None, Path::new("")).map_err(|failure| failure.error)?;
    assert!(run.summary.fills > 0);
    Ok(())
}
