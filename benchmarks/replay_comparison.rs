//! Compare a single reusable timestamp slot with the standard two-thread FIFO.
//! Both paths call the same feed, indicator kernels, and simulator.
use super::*;
use backtest_engine::event_engine::EventError;
use std::sync::Barrier;

pub trait Scheduled: Feed {
    fn drive(&self, producer: &mut IndicatorProducer, target: &mut impl Output) -> Result<()>;
}

pub trait Output {
    fn publish(&mut self, fill: impl FnOnce(&mut SnapshotBlock) -> Result<(), EventError>) -> Result<()>;
}

impl Output for SnapshotBlockProducer {
    fn publish(&mut self, fill: impl FnOnce(&mut SnapshotBlock) -> Result<(), EventError>) -> Result<()> {
        SnapshotBlockProducer::publish(self, fill).map_err(|e| anyhow::anyhow!("Publication failed: {e:?}"))?;
        Ok(())
    }
}

struct Direct<F> {
    slot: SnapshotBlock,
    consume: F,
}

impl<F: FnMut(&mut SnapshotBlock) -> Result<()>> Output for Direct<F> {
    fn publish(&mut self, fill: impl FnOnce(&mut SnapshotBlock) -> Result<(), EventError>) -> Result<()> {
        self.slot.clear();
        fill(&mut self.slot)?;
        (self.consume)(&mut self.slot)
    }
}

// Time entry to slot access, not indicator evaluation or portfolio work. This
// includes queue bookkeeping and scheduling, and is an upper bound on blocking.
struct TimedQueue {
    sender: SnapshotBlockProducer,
    acquire: Duration,
}

impl Output for TimedQueue {
    fn publish(&mut self, fill: impl FnOnce(&mut SnapshotBlock) -> Result<(), EventError>) -> Result<()> {
        let begin = Instant::now();
        self.sender.publish(|slot| {
            self.acquire += begin.elapsed();
            fill(slot)
        }).map_err(|e| anyhow::anyhow!("Publication failed: {e:?}"))?;
        Ok(())
    }
}

#[derive(Serialize, PartialEq, Eq, Clone)]
struct Audit {
    outcome: Outcome,
    event_order: u64,
    positions: Vec<i128>,
}

#[derive(Serialize)]
struct Run {
    seconds: f64,
    producer_acquire_ms: f64,
    consumer_acquire_ms: f64,
    blocks: usize,
    audit: Audit,
}

fn run(feed: &impl Scheduled, registry: &MarketRegistry, fifo: bool, start: &Barrier) -> Result<Run> {
    let plan = full_plan(false);
    let count = plan.requests().len();
    let instruments = registry.markets().iter().map(|market| market.len()).sum();
    let mut producer = IndicatorProducer::new(&plan, registry);
    let strategy = ExecutionStrategy::new(true, instruments);
    let mode = "fixed_cross";
    let settings = replay_settings(feed, mode, portfolio_config(registry, mode), DEFAULT_QUEUE);
    let (mut engine, mut simulator) = settings.create_engine(registry, count, strategy)?;
    engine.reserve_orders((feed.events() - feed.opening_events()) / ORDER_INTERVAL as usize + instruments, instruments);
    simulator.reserve_per_instrument(1, 0);
    let mut blocks = 0;
    let mut consume = |slot: &mut SnapshotBlock| -> Result<()> {
        blocks += 1;
        engine.process_block_with_simulator(slot, &mut simulator)?;
        Ok(())
    };
    let mut producer_wait = Duration::ZERO;
    let mut consumer_wait = Duration::ZERO;
    let width = feed.max_batch_events();
    let started;
    if fifo {
        let (sender, mut receiver) = settings.event_channel(width, count)
            .map_err(|_| anyhow::anyhow!("Invalid event channel"))?;
        let mut output = TimedQueue { sender, acquire: Duration::ZERO };
        start.wait();
        started = Instant::now();
        producer_wait = std::thread::scope(|scope| -> Result<Duration> {
            let worker = scope.spawn(move || -> Result<Duration> {
                feed.drive(&mut producer, &mut output)?;
                Ok(output.acquire)
            });
            let result = loop {
                let begin = Instant::now();
                match receiver.receive_mut(|block| {
                    consumer_wait += begin.elapsed();
                    consume(block)
                }) {
                    None => break Ok(()),
                    Some(Err(error)) => break Err(error),
                    Some(Ok(())) => (),
                }
            };
            drop(receiver);
            let produced = worker.join().map_err(|_| anyhow::anyhow!("Indicator producer panicked"))?;
            result?;
            produced
        })?;
    } else {
        let mut direct = Direct { slot: SnapshotBlock::new(1, width, count), consume: &mut consume };
        start.wait();
        started = Instant::now();
        feed.drive(&mut producer, &mut direct)?;
    }
    let seconds = started.elapsed().as_secs_f64();
    ensure!(blocks == feed.timestamps().div_ceil(if fifo { DEFAULT_QUEUE.timestamps } else { 1 }), "Missing replay blocks");
    let outcome = validate(feed, &engine, true)?;
    let positions = engine.portfolio().unwrap().quantity_lots(0).unwrap().to_vec();
    let audit = Audit { outcome, event_order: engine.strategy().event_order, positions };
    Ok(Run { seconds, producer_acquire_ms: producer_wait.as_secs_f64() * 1000.0,
        consumer_acquire_ms: consumer_wait.as_secs_f64() * 1000.0, blocks, audit })
}

/// Alternate trial order and separate queue costs from one-time input preparation.
pub fn compare(feed: &impl Scheduled, registry: &MarketRegistry, dataset: &str, report: &Path) -> Result<()> {
    let mut reference = None;
    let mut trials = Vec::new();
    for concurrency in [1, 2] {
        for round in 0..=3 {
            for fifo in [round % 2 == 1, round % 2 == 0] {
                let gate = Barrier::new(concurrency);
                let cpu = process_cpu_seconds();
                let runs = std::thread::scope(|scope| -> Result<Vec<Run>> {
                    let workers: Vec<_> = (0..concurrency).map(|_| scope.spawn(|| run(feed, registry, fifo, &gate))).collect();
                    workers.into_iter().map(|handle| handle.join().map_err(|_| anyhow::anyhow!("Replay panicked"))?).collect()
                })?;
                let cpu_seconds = elapsed_cpu(cpu).context("Process CPU clock unavailable")?;
                for item in &runs {
                    if let Some(expected) = &reference {
                        ensure!(&item.audit == expected, "Replay mismatch: {}", serde_json::to_string(&item.audit)?);
                    } else { reference = Some(item.audit.clone()); }
                }
                let mode = if fifo { "fifo64" } else { "direct" };
                let seconds = runs.iter().map(|item| item.seconds).fold(0.0_f64, f64::max);
                println!("{dataset} {concurrency}x {mode} {round}: {seconds:.3}s wall, {cpu_seconds:.3}s CPU");
                if round != 0 {
                    trials.push(serde_json::json!({
                        "mode": mode, "concurrency": concurrency, "round": round, "seconds": seconds,
                        "cpu_seconds": cpu_seconds, "runs": runs,
                    }));
                }
            }
        }
    }
    std::fs::write(report, serde_json::to_vec_pretty(&serde_json::json!({
        "dataset": dataset, "os": std::env::consts::OS, "events": feed.events(), "timestamps": feed.timestamps(),
        "fifo_timestamps": DEFAULT_QUEUE.timestamps, "blocks": DEFAULT_QUEUE.blocks, "wait": wait_name(DEFAULT_QUEUE.wait),
        "trials": trials
    }))?)?;
    Ok(())
}