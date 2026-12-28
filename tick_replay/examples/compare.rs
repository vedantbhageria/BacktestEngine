#[allow(dead_code)]
#[path="../../benchmarks/execution_replay.rs"]
mod execution_replay;

use anyhow::{Result, Context, ensure};
use backtest_engine::event_engine::{IndicatorProducer, SnapshotBlockProducer};
use backtest_engine::market::{MarketDefinition, MarketRegistry};
use execution_replay::Feed;
use std::{ops::Range, path::PathBuf, sync::Mutex, time::Instant};
use tick_replay::{Ticks, Tick, Counts, publish};

struct Input {
    files: Vec<Vec<PathBuf>>,
    range: Range<i64>,
    rows: usize,
    width: usize,
    memory: Option<Vec<Tick>>,
    counts: Mutex<Counts>,
}

impl Feed for Input {
    fn max_batch_events(&self) -> usize { self.width }
    fn events(&self) -> usize { self.counts.lock().unwrap().events }
    fn timestamps(&self) -> usize { self.counts.lock().unwrap().timestamps }
    fn produce(&self, producer: &mut IndicatorProducer, tx: &mut SnapshotBlockProducer) -> Result<()> {
        let counts = match &self.memory {
            Some(ticks) => publish(ticks.iter().copied().map(Ok), self.width, producer, tx)?,
            None => publish(Ticks::open(&self.files, self.range.clone(), self.rows)?, self.width, producer, tx)?,
        };
        *self.counts.lock().unwrap() = counts;
        Ok(())
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mode = args.next().context("compare <memory|stream> <start_us> <end_us> <batch_rows> <max_events_per_timestamp> <files...>")?;
    let start = args.next().context("start")?.parse()?;
    let end = args.next().context("end")?.parse()?;
    let rows = args.next().context("batch rows")?.parse()?;
    let width = args.next().context("width")?.parse()?;
    let paths: Vec<PathBuf> = args.map(PathBuf::from).collect();
    ensure!(width > 0 && !paths.is_empty(), "Missing files or zero width");
    let names = paths.iter().map(|path| path.file_stem().unwrap().to_string_lossy().into_owned()).collect();
    let registry = MarketRegistry::new(vec![MarketDefinition::new("Trades", names)?])?;
    let files = paths.into_iter().map(|path| vec![path]).collect::<Vec<_>>();
    let started = Instant::now();
    let memory = match mode.as_str() {
        "memory" => Some(Ticks::open(&files, start..end, rows)?.collect::<Result<Vec<_>>>()?),
        "stream" => None,
        _ => anyhow::bail!("Unknown mode"),
    };
    let feed = Input { files, range: start..end, rows, width, memory, counts: Mutex::default() };
    let measurement = execution_replay::sparse_measurement(&feed, &registry)?;
    let total = started.elapsed().as_secs_f64();
    println!("{}", serde_json::json!({"mode": mode, "total_seconds": total, "replay": measurement }));
    Ok(())
}
