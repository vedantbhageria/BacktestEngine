use backtest_engine::event_engine::{CentralEventEngine, IndicatorProducer, SnapshotView, Strategy, event_block_channel};
use backtest_engine::execution::ExecutionSimulator;
use backtest_engine::indicator_plan::{IndicatorPlan, IndicatorRequest, IndicatorSpec, IndicatorUsage, IndicatorValue};
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
use backtest_engine::order::{OrderActions, OrderKind, OrderRequest, OrderUpdate, Side};
use backtest_engine::sandbox::SandboxSettings;
use live_data::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const MINUTE: i64 = 60_000_000_000;
/// 2026-12-25 00:00 UTC.
const DAY: i64 = 1_798_156_800_000_000_000;

struct Folder(PathBuf);
impl Folder {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!("live-data-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Folder { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }

fn registry() -> MarketRegistry {
    MarketRegistry::new(vec![MarketDefinition::new("Test", vec!["A".into(), "BRK.B".into()]).unwrap()]).unwrap()
}
fn id(slot: u32) -> InstrumentId { InstrumentId::new(0, slot) }
fn trade(slot: u32, time_us: i64, price: i64) -> LiveEvent { LiveEvent::trade(id(slot), time_us * 1000, price * SCALE / 100, 3 * SCALE as u64, Some(Side::Buy)) }
fn candle(slot: u32, minute: i64) -> LiveEvent {
    let price = (100 + minute % 50) * SCALE;
    LiveEvent::candle(id(slot), DAY + minute * MINUTE, DAY + (minute + 1) * MINUTE, [price, price + 2, price - 3, price + 1], 7 * SCALE as u64)
}
fn plan() -> IndicatorPlan {
    IndicatorPlan::new(vec![IndicatorRequest { spec: IndicatorSpec::Sma(3.try_into().unwrap()), usage: IndicatorUsage::Strategy }]).unwrap()
}

/// Remembers everything it saw, and trades now and then.
#[derive(Default, Debug, PartialEq)]
struct Watcher { seen: Vec<(i64, Vec<(u32, f64, IndicatorValue)>)>, previous: Vec<Option<f64>>, updates: Vec<String> }
impl Strategy for Watcher {
    fn look_back(&self) -> usize { 4 }
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, orders: &mut OrderActions<'_>) {
        self.seen.push((view.timestamp_ns(), view.iter().map(|event| (event.instrument.slot, event.bar.close, event.indicators[0])).collect()));
        self.previous.push(view.past(id(0), 4).map(|past| past.bar.close));
        if self.seen.len() % 5 == 0 {
            let side = if self.seen.len() % 10 == 0 { Side::Sell } else { Side::Buy };
            orders.submit(OrderRequest { instrument: id(0), side, quantity_lots: 1, kind: OrderKind::Market }).unwrap();
        }
    }
    fn on_order_update(&mut self, update: &OrderUpdate, _: &mut OrderActions<'_>) { self.updates.push(format!("{:?}", update.report)); }
}

fn engine() -> (CentralEventEngine<Watcher>, ExecutionSimulator) {
    SandboxSettings::default().create_engine(&registry(), 1, Watcher::default()).unwrap()
}
fn runner(on_gap: OnGap) -> StrategyRunner<Watcher> {
    let (engine, simulator) = engine();
    StrategyRunner::new(&plan(), &registry(), engine, simulator, on_gap)
}

/// Record these moments, without losing any.
fn record(folder: &Folder, moments: &[Vec<LiveEvent>]) -> Recording { record_with(folder, moments, RecorderSettings::default()) }

fn record_with(folder: &Folder, moments: &[Vec<LiveEvent>], settings: RecorderSettings) -> Recording {
    let mut hub = Hub::new(&registry());
    let inbox = hub.queue("recorder", 1024, WhenFull::Wait).unwrap();
    let recorder = Recorder::start(&folder.0, &registry(), inbox, settings).unwrap();
    for moment in moments { hub.publish(moment).unwrap(); }
    drop(hub);
    recorder.finish().unwrap()
}

#[test]
fn a_strategy_sees_the_same_live_and_when_its_recording_is_replayed() {
    let folder = Folder::new();
    // Crosses hours, repeats prices, and has three trades in one moment.
    let moments = (0..400).map(|step: i64| {
        let time = DAY / 1000 + 5 + step * 37_000_001;
        let price = 10_000 + (step * 7919) % 301;
        if step % 9 == 4 { vec![trade(0, time, price), trade(0, time, price + 1), trade(1, time, price * 2)] }
        else { vec![trade((step % 3 == 0) as u32, time, price)] }
    }).collect::<Vec<_>>();

    let mut hub = Hub::new(&registry());
    let mut inbox = hub.queue("strategy", 8, WhenFull::Wait).unwrap();
    let recorder = Recorder::start(&folder.0, &registry(), hub.queue("recorder", 8, WhenFull::Wait).unwrap(), RecorderSettings::default()).unwrap();
    let live = std::thread::spawn(move || {
        let mut runner = runner(OnGap::Stop);
        runner.run(&mut inbox).unwrap();
        runner.engine.into_strategy()
    });
    for moment in &moments { hub.publish(moment).unwrap(); }
    drop(hub);
    let (live, recording) = (live.join().unwrap(), recorder.finish().unwrap());
    assert_eq!((recording.status.lost, recording.logs.len()), (0, 1));
    let report = recording.parquet[0].1.as_ref().unwrap();
    assert_eq!(report.ticks, recording.status.saved);

    let files = ["A", "BRK.B"].map(|symbol| recording.parquet[0].0.join("Test/ticks").join(symbol).join("2026-12-25.parquet"));
    assert_eq!(report.files, files);
    let ticks = tick_replay::Ticks::open(&files.map(|file| vec![file]), i64::MIN..i64::MAX, 64).unwrap();
    let (mut engine, mut simulator) = engine();
    let mut producer = IndicatorProducer::new(&plan(), &registry());
    let (mut tx, mut rx) = event_block_channel(8, 64, 4, 1).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(move || tick_replay::publish(ticks, 4, &mut producer, &mut tx).unwrap());
        while let Some(result) = rx.receive_mut(|block| engine.process_block_with_simulator(block, &mut simulator)) { result.unwrap(); }
    });
    let replayed = engine.into_strategy();
    assert_eq!((live.seen.len(), live.previous.iter().flatten().count() > 100, live.updates.len() > 100), (400, true, true));
    assert_eq!(live, replayed);
}

#[test]
fn opening_prices_and_candles_reach_the_strategy_together_per_minute() {
    let mut hub = Hub::new(&registry());
    let mut inbox = hub.strategy("strategy", 64).unwrap();
    for minute in 0..12 {
        let opens = [0, 1].map(|slot| LiveEvent::open(id(slot), DAY + minute * MINUTE, 100 * SCALE));
        hub.publish(&opens).unwrap();
        hub.publish(&[candle(0, minute), candle(1, minute)]).unwrap();
    }
    drop(hub);
    let mut runner = runner(OnGap::Stop);
    runner.run(&mut inbox).unwrap();
    let watcher = runner.engine.strategy();
    assert_eq!(watcher.seen.len(), 12);
    assert!(watcher.seen.iter().all(|(_, events)| events.len() == 2));
    assert!(watcher.updates.iter().any(|update| update.contains("Fill")), "{:?}", watcher.updates);
}

#[test]
fn a_stuck_or_stopped_strategy_does_not_delay_anyone_else() {
    let folder = Folder::new();
    let mut hub = Hub::new(&registry());
    let mut stuck = hub.strategy("stuck", 4).unwrap();
    drop(hub.strategy("stopped", 4).unwrap());
    let mut healthy = hub.strategy("healthy", 1 << 14).unwrap();
    let inbox = hub.queue("recorder", 1 << 14, WhenFull::Skip).unwrap();
    let recorder = Recorder::start(&folder.0, &registry(), inbox, RecorderSettings::default()).unwrap();
    let started = Instant::now();
    for step in 0..10_000 { hub.publish(&[trade(0, step, 100)]).unwrap(); }
    assert!(started.elapsed() < Duration::from_secs(5));
    let status = hub.status().map(|status| (status.name.as_str(), status.state, status.sent, status.missed)).collect::<Vec<_>>();
    assert_eq!(status, [("stuck", State::FellBehind, 4, 9_996), ("stopped", State::Closed, 0, 10_000),
                        ("healthy", State::Connected, 10_000, 0), ("recorder", State::Connected, 10_000, 0)]);
    drop(hub);
    for step in 0..10_000 { assert_eq!(healthy.receive().unwrap().time_ns, step * 1000); }
    assert_eq!(healthy.receive(), Err(End::FeedFinished));
    // The stuck one still gets what was queued, and then learns why it ended.
    assert!(matches!(runner(OnGap::Stop).run(&mut stuck), Err(LiveError::FellBehind)));
    let recording = recorder.finish().unwrap();
    assert_eq!((recording.status.saved, recording.status.lost), (10_000, 0));
}

#[test]
fn a_recorder_that_cannot_keep_up_counts_every_lost_event() {
    for continues in [false, true] {
        let folder = Folder::new();
        let mut hub = Hub::new(&registry());
        hub.publish(&[trade(0, 0, 100)]).unwrap();
        let inbox = hub.queue("recorder", 4, WhenFull::Skip).unwrap();
        // Nothing is read yet, so 4 fit and 6 do not.
        for step in 1..=10 { hub.publish(&[trade(0, step, 100)]).unwrap(); }
        let recorder = Recorder::start(&folder.0, &registry(), inbox, RecorderSettings::default()).unwrap();
        if continues {
            while recorder.status().saved < 4 { std::thread::yield_now(); }
            hub.publish(&[trade(0, 11, 100)]).unwrap();
        }
        drop(hub);
        let recording = recorder.finish().unwrap();
        assert_eq!((recording.status.saved, recording.status.lost), (4 + u64::from(continues), 6));
        // The log itself shows a loss once a later event is in it.
        assert_eq!(recording.parquet[0].1.as_ref().unwrap().lost_events, if continues { 6 } else { 0 });
    }
}

#[test]
fn a_crash_is_repaired_at_the_next_start() {
    let folder = Folder::new();
    let raw = RecorderSettings { convert: false, compress: false, ..Default::default() };
    let crashed = record_with(&folder, &(1..=20).map(|step| vec![trade(0, step, 100 + step)]).collect::<Vec<_>>(), raw);
    // Cut in the middle of an event, and in the middle of a conversion.
    let bytes = std::fs::read(&crashed.logs[0]).unwrap();
    std::fs::write(&crashed.logs[0], &bytes[..bytes.len() - 30]).unwrap();
    std::fs::create_dir_all(folder.0.join("parquet/1970-01-01_001.partial/Test")).unwrap();
    std::fs::write(folder.0.join("notes.log"), "not a recording").unwrap();

    let next = record(&folder, &(21..=25).map(|step| vec![trade(0, step, 100 + step)]).collect::<Vec<_>>());
    let ticks = next.parquet.iter().map(|(path, report)| (path.file_name().unwrap().to_str().unwrap(), report.as_ref().unwrap().ticks)).collect::<Vec<_>>();
    assert_eq!(ticks, [("1970-01-01_001", 19), ("1970-01-01_002", 5)]);
    assert!(next.compress_errors.is_empty() && !crashed.logs[0].exists());
    assert_eq!(std::fs::read(folder.0.join("notes.log")).unwrap(), b"not a recording");
    // Nothing is left to do.
    assert!(record(&folder, &[]).parquet.is_empty());
}

#[test]
fn a_failed_conversion_keeps_the_log_and_is_tried_again_at_the_next_start() {
    let folder = Folder::new();
    // Something is in the way of the folder for converted logs.
    std::fs::write(folder.0.join("parquet"), "").unwrap();
    let failed = record(&folder, &[vec![trade(0, 1, 100)]]);
    assert!(failed.parquet[0].1.is_err() && failed.logs[0].exists() && failed.logs[0].extension().unwrap() == "log");
    std::fs::remove_file(folder.0.join("parquet")).unwrap();
    assert_eq!(record(&folder, &[]).parquet[0].1.as_ref().unwrap().ticks, 1);
}

#[test]
fn two_recorders_cannot_share_a_folder() {
    let folder = Folder::new();
    let mut hub = Hub::new(&registry());
    let mut start = || Recorder::start(&folder.0, &registry(), hub.recorder(8).unwrap(), RecorderSettings::default());
    let first = start().unwrap();
    assert!(start().err().unwrap().to_string().contains("Another recorder"));
    drop(hub);
    first.finish().unwrap();
}

#[test]
fn late_trades_and_backfilled_candles_end_up_in_their_place() {
    let folder = Folder::new();
    let mut hub = Hub::new(&registry());
    let inbox = hub.recorder(1 << 12).unwrap();
    for step in 0..50 {
        // Trades 7, 17, ... of A come three steps late. Midnight is between
        // trade 27 and its arrival.
        let time = DAY / 1000 - 27_500_000 + step * 1_000_000;
        if step % 10 != 7 { hub.publish(&[trade(0, time, 100 + step)]).unwrap(); }
        if step % 10 == 9 { hub.publish_late(&trade(0, time - 2_000_000, 98 + step), false).unwrap(); }
    }
    for minute in [0, 1, 4, 5] { hub.publish(&[candle(0, minute), candle(1, minute)]).unwrap(); }
    for minute in [3, 2] { for slot in [1, 0] { hub.publish_late(&candle(slot, minute), false).unwrap(); } }
    drop(hub);
    let recording = Recorder::start(&folder.0, &registry(), inbox, RecorderSettings::default()).unwrap().finish().unwrap();
    assert_eq!((recording.logs.len(), recording.status.lost), (2, 0));
    // The order of the logs, or a log given twice, does not matter.
    let logs = [&recording.logs[1], &recording.logs[0], &recording.logs[1]];
    let report = convert(&logs, &folder.0.join("joined")).unwrap();
    assert_eq!((report.ticks, report.candles, report.lost_events, report.left_out.len()), (50, 12, 0, 0));
    // The trades pass midnight, so there are two files.
    let files = report.files.iter().filter(|file| file.starts_with(folder.0.join("joined/Test/ticks/A"))).cloned().collect::<Vec<_>>();
    assert_eq!(files.len(), 2);
    let prices = tick_replay::Ticks::open(&[files], i64::MIN..i64::MAX, 8).unwrap().map(|tick| tick.unwrap().trade.price).collect::<Vec<_>>();
    assert_eq!(prices, (0..50).map(|step| (100 + step) as f64 / 100.0).collect::<Vec<_>>());
}

#[test]
fn many_connections_with_mixed_up_messages_give_complete_data() {
    let folder = Folder::new();
    let symbols = (0..800).map(|i| format!("S{i:03}")).collect::<Vec<_>>();
    let registry = MarketRegistry::new(vec![MarketDefinition::new("Test", symbols).unwrap()]).unwrap();
    let mut hub = Hub::new(&registry);
    let recorder = Recorder::start(&folder.0, &registry, hub.recorder(1 << 16).unwrap(), RecorderSettings::default()).unwrap();
    let mut inbox = hub.strategy("strategy", 1 << 16).unwrap();
    let (engine, simulator) = SandboxSettings::default().create_engine(&registry, 1, Watcher::default()).unwrap();
    let mut runner = StrategyRunner::new(&plan(), &registry, engine, simulator, OnGap::Stop);
    let strategy = std::thread::spawn(move || { runner.run(&mut inbox).unwrap(); runner.engine.into_strategy() });
    let (sender, events) = std::sync::mpsc::channel();
    let connections = (0..8).map(|connection| {
        let sender = sender.clone();
        std::thread::spawn(move || {
            for minute in 0..20 {
                for slot in (0..800).rev().filter(|slot| slot % 8 == connection) {
                    let end = DAY + (minute + 1) * MINUTE;
                    // The next minute starts before this one is reported.
                    let _ = sender.send(LiveEvent::open(id(slot), end, 100 * SCALE));
                    let _ = sender.send(trade(slot, end / 1000 + i64::from(slot % 5), 100));
                    // S013 stays silent for one minute, and S100 sends a wrong price.
                    if (slot, minute) != (13, 9) { let _ = sender.send(candle(slot, minute)); }
                    if slot == 100 { let _ = sender.send(LiveEvent::trade(id(slot), end, -1, 1, None)); }
                    if slot == 200 { let _ = sender.send(candle(slot, minute)); }
                }
            }
        })
    }).collect::<Vec<_>>();
    drop(sender);
    // The test sends 20 minutes at once, so hold everything until the end.
    let mut watched = 0;
    let settings = FeedSettings { hold: Duration::from_secs(60), ..Default::default() };
    let report = Feed::new(hub, settings).run(&events, Duration::from_millis(1), |_| watched += 1);
    for connection in connections { connection.join().unwrap(); }
    assert_eq!((report.received, report.late, report.repeated, report.refused), (48_000 - 1 + 40, 0, 20, 20));
    assert!(watched > 0);

    let watcher = strategy.join().unwrap();
    let candles = watcher.seen.iter().filter(|(_, events)| events.len() >= 799).map(|(time, events)| (*time, events.len())).collect::<Vec<_>>();
    assert_eq!(candles, (0..20).map(|minute| (DAY + (minute + 1) * MINUTE, 800 - usize::from(minute == 9))).collect::<Vec<_>>());
    let recording = recorder.finish().unwrap();
    assert_eq!((recording.status.lost, recording.status.write_errors), (0, 0));
    let report = recording.parquet[0].1.as_ref().unwrap();
    assert_eq!((report.candles, report.ticks, report.files.len()), (799 * 20, 800 * 20, 800 + 799));
    assert_eq!(report.left_out, [("S013".to_owned(), "1 of 20 minutes are missing".to_owned())]);
    assert_eq!(report.missing_minutes, [MissingMinutes { symbol: "S013".into(), first_ms: (DAY + 9 * MINUTE) / 1_000_000, minutes: 1 }]);
}

#[test]
fn a_log_cut_anywhere_converts_up_to_the_last_complete_event() {
    let folder = Folder::new();
    let raw = RecorderSettings { convert: false, compress: false, ..Default::default() };
    let recording = record_with(&folder, &(1..=20).map(|step| vec![trade(0, step, 100 + step)]).collect::<Vec<_>>(), raw);
    let whole = std::fs::read(&recording.logs[0]).unwrap();
    let header = whole.len() - 20 * 80;
    for (case, length) in (header..=whole.len()).step_by(37).chain([whole.len()]).enumerate() {
        let (log, output) = (folder.0.join(format!("cut{case}.log")), folder.0.join(format!("cut{case}")));
        std::fs::write(&log, &whole[..length]).unwrap();
        let report = convert(&[&log], &output).unwrap();
        assert_eq!((report.ticks, report.ignored_bytes), (((length - header) / 80) as u64, ((length - header) % 80) as u64));
    }
    let mut damaged = whole.clone();
    damaged[header + 80 * 12 + 45] ^= 1;
    let log = folder.0.join("damaged.log");
    std::fs::write(&log, damaged).unwrap();
    let report = convert(&[&log], &folder.0.join("damaged")).unwrap();
    assert_eq!((report.ticks, report.ignored_bytes), (12, 8 * 80));
    std::fs::write(&log, &whole[..header - 3]).unwrap();
    assert!(convert(&[&log], &folder.0.join("no-header")).is_err());
    assert!(!folder.0.join("no-header").exists() && !folder.0.join("no-header.partial").exists());
    // An earlier result is never replaced.
    assert!(convert(&[&recording.logs[0]], &folder.0.join("damaged")).is_err());
}

#[test]
fn a_million_trades_keep_their_times_across_file_sections() {
    let folder = Folder::new();
    let mut hub = Hub::new(&registry());
    let recorder = Recorder::start(&folder.0, &registry(), hub.queue("recorder", 1 << 12, WhenFull::Wait).unwrap(), RecorderSettings::default()).unwrap();
    let count = 1_000_100;
    for step in 0..count { hub.publish(&[trade(0, 1 + step, 100 + step % 7)]).unwrap(); }
    drop(hub);
    let recording = recorder.finish().unwrap();
    let files = &recording.parquet.last().unwrap().1.as_ref().unwrap().files;
    let mut seen = 0;
    for ticks in tick_replay::Ticks::open(&[files.clone()], i64::MIN..i64::MAX, 8192).unwrap() {
        let tick = ticks.unwrap();
        assert_eq!((tick.trade.timestamp_ns, tick.trade.price), ((1 + seen) * 1000, (100 + seen % 7) as f64 / 100.0));
        seen += 1;
    }
    assert_eq!(seen, count);
}

#[test]
fn missing_minutes_are_reported_and_can_be_filled_from_another_log() {
    let (folder, extra) = (Folder::new(), Folder::new());
    // A starts two minutes earlier and misses 5 to 7, so B alone has the most
    // candles, from 2 to 10.
    let mut moments = Vec::new();
    for minute in 0..12 {
        let mut moment = Vec::new();
        if !(5..8).contains(&minute) { moment.push(candle(0, minute)); }
        if (2..11).contains(&minute) { moment.push(candle(1, minute)); }
        moments.push(moment);
    }
    moments.insert(8, vec![LiveEvent::gap(id(0), DAY + 5 * MINUTE, DAY + 8 * MINUTE)]);
    let recording = record(&folder, &moments);
    let report = recording.parquet[0].1.as_ref().unwrap();
    assert_eq!(report.missing_minutes, [MissingMinutes { symbol: "A".into(), first_ms: (DAY + 5 * MINUTE) / 1_000_000, minutes: 3 }]);
    assert_eq!(report.gaps, [Gap { symbol: "A".into(), start_ns: DAY + 5 * MINUTE, end_ns: DAY + 8 * MINUTE }]);
    assert_eq!((report.candles, report.unused_candles, report.files.len(), report.left_out[0].0.as_str()), (9, 9, 1, "A"));

    // The overlap repeats minute 4, which is harmless.
    let filler = record(&extra, &(4..8).map(|minute| vec![candle(0, minute)]).collect::<Vec<_>>());
    let report = convert(&[&recording.logs[0], &filler.logs[0]], &folder.0.join("filled")).unwrap();
    assert!(report.missing_minutes.is_empty());
    assert_eq!((report.candles, report.unused_candles, report.files.len()), (18, 3, 2));

    let other = Folder::new();
    let changed = record(&other, &[vec![LiveEvent::candle(id(0), DAY + 4 * MINUTE, DAY + 5 * MINUTE, [1; 4], 1)]]);
    let report = convert(&[&recording.logs[0], &changed.logs[0]], &folder.0.join("conflict")).unwrap();
    assert!(report.left_out[0].0 == "A" && report.left_out[0].1.contains("Two different candles"), "{report:?}");
    assert_eq!((report.candles, report.files.len()), (9, 1));
}

#[test]
fn each_utc_day_gets_its_own_log_and_restarts_never_overwrite() {
    let folder = Folder::new();
    let moments = (1438..1443).map(|minute| vec![candle(0, minute)]).collect::<Vec<_>>();
    let first = record(&folder, &moments);
    let names = |recording: &Recording| recording.logs.iter().map(|log| log.file_name().unwrap().to_str().unwrap().to_owned()).collect::<Vec<_>>();
    assert_eq!(names(&first), ["2026-12-25_001.log.zst", "2026-12-26_001.log.zst"]);
    // The last candle of a day ends at midnight and stays with that day.
    assert_eq!(first.parquet.iter().map(|(_, report)| report.as_ref().unwrap().candles).collect::<Vec<_>>(), [2, 3]);
    let second = record(&folder, &moments);
    assert_eq!(names(&second), ["2026-12-25_002.log.zst", "2026-12-26_002.log.zst"]);
    let joined = convert(&first.logs, &folder.0.join("joined")).unwrap();
    assert_eq!((joined.candles, joined.missing_minutes.len()), (5, 0));
}

#[test]
fn a_lost_connection_stops_a_strategy_unless_it_opted_out() {
    let events = [trade(0, 1, 100), LiveEvent::gap(id(0), 1000, 5000), trade(0, 5, 101)];
    for (on_gap, seen, passed) in [(OnGap::Stop, 1, 0), (OnGap::Continue, 2, 1)] {
        let mut hub = Hub::new(&registry());
        let mut inbox = hub.strategy("strategy", 8).unwrap();
        for event in events { hub.publish(&[event]).unwrap(); }
        drop(hub);
        let mut runner = runner(on_gap);
        let result = runner.run(&mut inbox);
        assert_eq!(matches!(result, Err(LiveError::Gap { start_ns: 1000, end_ns: 5000, .. })), on_gap == OnGap::Stop);
        assert_eq!((runner.engine.strategy().seen.len(), runner.gaps_passed), (seen, passed));
    }
}

#[test]
fn bad_input_is_refused_whole() {
    let mut hub = Hub::new(&registry());
    let mut inbox = hub.strategy("strategy", 8).unwrap();
    hub.publish(&[trade(0, 10, 100)]).unwrap();
    let cases = [
        (vec![], FeedError::Empty),
        (vec![trade(0, 9, 100)], FeedError::OutOfOrder),
        (vec![trade(0, 10, 100), trade(2, 10, 100)], FeedError::UnknownInstrument),
        (vec![trade(0, 10, 100), trade(1, 11, 100)], FeedError::MixedBatch),
        (vec![trade(0, 10, 100), LiveEvent::open(id(1), 10_000, 5)], FeedError::MixedBatch),
        (vec![LiveEvent::trade(id(0), 10_001, 1, 1, None)], FeedError::Invalid),
        (vec![LiveEvent::candle(id(0), 0, 60_000, [5, 4, 3, 4], 1)], FeedError::Invalid),
        (vec![trade(1, 10, 0)], FeedError::Invalid),
        (vec![LiveEvent::candle(id(0), 60_000, 60_000, [5; 4], 1)], FeedError::Invalid),
    ];
    for (events, error) in cases { assert_eq!(hub.publish(&events), Err(error)); }
    hub.publish(&[trade(1, 10, 100)]).unwrap();
    assert_eq!([inbox.receive().unwrap().sequence, inbox.receive().unwrap().sequence], [1, 2]);
    assert!(inbox.is_empty());
}
