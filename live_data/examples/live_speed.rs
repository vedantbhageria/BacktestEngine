//! live_speed FOLDER [TRADES] [SECONDS]
//! Streams 800 instruments through a feed, four strategies and the recorder,
//! with mixed-up messages and all candles closing at once every second.
//! Then converts a log of TRADES trades (default 20 million). SECONDS is the
//! length of each stream (default 8).

use anyhow::{Result, ensure};
use backtest_engine::event_engine::{SnapshotView, Strategy};
use backtest_engine::indicator_plan::{IndicatorPlan, IndicatorRequest, IndicatorSpec, IndicatorUsage};
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
use backtest_engine::order::OrderActions;
use backtest_engine::sandbox::SandboxSettings;
use live_data::*;
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const INSTRUMENTS: u32 = 800;
const CONNECTIONS: u32 = 8;
const STRATEGIES: usize = 4;
const HOLD: Duration = Duration::from_millis(250);
/// Messages arrive up to this much after their time.
const JITTER_US: u64 = 50_000;

fn now_us() -> i64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64 }

struct Delays { trades: Vec<u32>, candles: u64 }
impl Strategy for Delays {
    fn look_back(&self) -> usize { 50 }
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, _: &mut OrderActions<'_>) {
        let events = view.iter().count();
        if events > 100 { self.candles += events as u64; }
        else { self.trades.push((now_us() - view.timestamp_ns() / 1000).clamp(0, i64::from(u32::MAX)) as u32); }
    }
}

struct Random(u64);
impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % limit
    }
}

fn connection(number: u32, rate: u64, seconds: u64, begin_us: i64, sender: &mpsc::Sender<LiveEvent>) {
    let slots = (0..INSTRUMENTS).filter(|slot| slot % CONNECTIONS == number).collect::<Vec<_>>();
    let mut random = Random(u64::from(number) + 1);
    let (mut sent, mut second) = (0, 0);
    while sent < rate * seconds {
        let now = now_us();
        let elapsed = (now - begin_us).max(0) as u64;
        while second < elapsed / 1_000_000 && second < seconds {
            second += 1;
            let end = (begin_us + second as i64 * 1_000_000) * 1000;
            for &slot in &slots {
                let id = InstrumentId::new(0, slot);
                let _ = sender.send(LiveEvent::open(id, end, 100 * SCALE));
                let _ = sender.send(LiveEvent::candle(id, end - 60_000_000_000, end, [100 * SCALE; 4], SCALE as u64));
            }
        }
        while sent < (elapsed * rate / 1_000_000).min(rate * seconds) {
            let id = InstrumentId::new(0, slots[random.below(slots.len() as u64) as usize]);
            let time = (now - random.below(JITTER_US) as i64) * 1000;
            let _ = sender.send(LiveEvent::trade(id, time, 100 * SCALE + random.below(1_000_000) as i64, 1 + random.below(SCALE as u64), None));
            sent += 1;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn stream(folder: &Path, registry: &MarketRegistry, rate: u64, seconds: u64) -> Result<()> {
    println!("{INSTRUMENTS} instruments, {rate} trades a second, {STRATEGIES} strategies and the recorder");
    let plan = IndicatorPlan::new([20, 50].map(|period| IndicatorRequest { spec: IndicatorSpec::Ema(period.try_into().unwrap()), usage: IndicatorUsage::Strategy }).into())?;
    let mut hub = Hub::new(registry);
    let recorder = Recorder::start(folder, registry, hub.recorder(1 << 18).unwrap(), RecorderSettings { convert: false, compress: false, ..Default::default() })?;
    let strategies = (0..STRATEGIES).map(|index| {
        let mut inbox = hub.strategy(&format!("strategy {index}"), 1 << 16).unwrap();
        let strategy = Delays { trades: Vec::with_capacity((rate * seconds) as usize), candles: 0 };
        let (engine, simulator) = SandboxSettings::default().create_engine(registry, 2, strategy).unwrap();
        let mut runner = StrategyRunner::new(&plan, registry, engine, simulator, OnGap::Stop);
        std::thread::spawn(move || { let result = runner.run(&mut inbox); (result, runner.engine.into_strategy()) })
    }).collect::<Vec<_>>();
    let (sender, events) = mpsc::channel();
    let begin_us = now_us() + 100_000;
    for number in 0..CONNECTIONS {
        let sender = sender.clone();
        std::thread::spawn(move || connection(number, rate / u64::from(CONNECTIONS), seconds, begin_us, &sender));
    }
    drop(sender);
    let mut missed = 0;
    let feed = Feed::new(hub, FeedSettings { hold: HOLD, ..Default::default() })
        .run(&events, Duration::from_millis(100), |feed| missed = feed.hub().status().map(|status| status.missed).sum::<u64>());
    println!("  received {}, late {}, refused {}, missed by a queue {missed}", feed.received, feed.late, feed.refused);
    for (index, strategy) in strategies.into_iter().enumerate() {
        let (result, strategy) = strategy.join().unwrap();
        let mut delays = strategy.trades;
        delays.sort_unstable();
        let at = |part: f64| f64::from(delays[(part * (delays.len() - 1) as f64) as usize]) / 1000.0;
        println!("  strategy {index}: {result:?}, {} candles, delay median {:.0} ms, 99% {:.0} ms, worst {:.0} ms", strategy.candles, at(0.5), at(0.99), at(1.0));
    }
    let status = recorder.finish()?.status;
    println!("  recorder: saved {}, lost {}, errors {}", status.saved, status.lost, status.write_errors);
    ensure!(status.saved == feed.received && status.lost == 0, "Events are missing");
    Ok(())
}

fn main() -> Result<()> {
    let mut arguments = std::env::args().skip(1);
    let folder = arguments.next().ok_or_else(|| anyhow::anyhow!("Usage: live_speed FOLDER [TRADES] [SECONDS]"))?;
    let trades = arguments.next().map_or(Ok(20_000_000), |text| text.parse::<u64>())?;
    let seconds = arguments.next().map_or(Ok(8), |text| text.parse::<u64>())?;
    let folder = Path::new(&folder);
    let registry = MarketRegistry::new(vec![MarketDefinition::new("Test", (0..INSTRUMENTS).map(|i| format!("S{i}")).collect()).unwrap()]).unwrap();
    for rate in [10_000, 50_000, 100_000] { stream(&folder.join(rate.to_string()), &registry, rate, seconds)?; }

    let mut hub = Hub::new(&registry);
    let settings = RecorderSettings { convert: false, compress: false, ..Default::default() };
    let recorder = Recorder::start(&folder.join("long"), &registry, hub.queue("recorder", 1 << 16, WhenFull::Wait).unwrap(), settings)?;
    let mut random = Random(9);
    let mut prices = vec![100 * SCALE; INSTRUMENTS as usize];
    let started = Instant::now();
    for number in 0..trades {
        let slot = random.below(u64::from(INSTRUMENTS)) as usize;
        prices[slot] += (random.below(2001) as i64 - 1000) * 1000;
        let time = 1_798_156_800_000_000_000 + number as i64 * 1_000_000 + random.below(1000) as i64 * 1000;
        hub.publish(&[LiveEvent::trade(InstrumentId::new(0, slot as u32), time, prices[slot], random.below(5 * SCALE as u64), None)])?;
    }
    drop(hub);
    let logs = recorder.finish()?.logs;
    println!("{trades} trades written to a log in {:.1} s", started.elapsed().as_secs_f64());
    // The same work as at the end of a day: convert, then compress.
    let started = Instant::now();
    let report = convert(&logs, &folder.join("long/converted"))?;
    println!("  converted in {:.1} s", started.elapsed().as_secs_f64());
    let size = |paths: &[std::path::PathBuf]| paths.iter().map(|path| std::fs::metadata(path).map_or(0, |data| data.len())).sum::<u64>() as f64 / 1e6;
    println!("  log {:.0} MB, {} Parquet files {:.0} MB", size(&logs), report.files.len(), size(&report.files));
    let started = Instant::now();
    let mut hub = Hub::new(&registry);
    let settings = RecorderSettings { convert: false, ..Default::default() };
    let again = Recorder::start(&folder.join("long"), &registry, hub.recorder(8).unwrap(), settings)?;
    drop(hub);
    ensure!(again.finish()?.compress_errors.is_empty(), "Compression failed");
    println!("  compressed in {:.1} s to {:.0} MB", started.elapsed().as_secs_f64(), size(&logs.iter().map(|log| log.with_extension("log.zst")).collect::<Vec<_>>()));
    Ok(())
}
