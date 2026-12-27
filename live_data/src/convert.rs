//! Turns logs into the Parquet files that backtests read.
//!
//!   OUT/MARKET/candles/SYMBOL.parquet   a data folder for the desktop app
//!   OUT/MARKET/ticks/SYMBOL.parquet     input for `tick_replay`

use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Int8Array, Int64Array, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use backtest_engine::order::Side;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use crate::event::{Body, LiveEvent, SCALE};
use crate::recorder::LogReader;

const MINUTE_MS: i64 = 60_000;
const BATCH: usize = 2048;
const TICKS_PER_GROUP: usize = 1_000_000;
const CANDLES_PER_GROUP: usize = 10_080;
/// Trades of all instruments kept in memory before some are written.
const BUFFER_BYTES: usize = 256 << 20;

/// A time without a connection, as reported by the feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gap { pub symbol: String, pub start_ns: i64, pub end_ns: i64 }

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingMinutes { pub symbol: String, pub first_ms: i64, pub minutes: i64 }

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub files: Vec<PathBuf>,
    pub candles: u64,
    pub ticks: u64,
    /// The app needs every instrument of a market to cover the same minutes.
    /// The converter picks the period and instruments that keep the most
    /// candles. These are the candles it could not use.
    pub unused_candles: u64,
    /// Instruments without a candle file, and why. The others are not affected.
    pub left_out: Vec<(String, String)>,
    /// What the instruments left out are missing. Convert again with an extra
    /// log that holds these candles.
    pub missing_minutes: Vec<MissingMinutes>,
    /// Instruments without any candle or trade.
    pub silent: Vec<String>,
    pub gaps: Vec<Gap>,
    /// Events that are in none of the logs, although the recorder was running.
    pub lost_events: u64,
    /// Bytes at the end of a log that a crash left incomplete.
    pub ignored_bytes: u64,
}

type Candle = ([i64; 4], u64);
type Instrument = (String, String);
type Tick = (i64, i64, u64, Option<Side>);

/// Everything known about one instrument, except trades that came in order.
struct Series { name: Instrument, candles: BTreeMap<i64, Candle>, problem: Option<String>, ticks: u64, last_us: i64, late: Vec<Tick> }

/// Convert logs into the new folder `output`, which appears only once complete.
/// Give several logs to join them, for example to fill missing minutes. A
/// repeated candle is fine if it is identical.
pub fn convert(logs: &[impl AsRef<Path>], output: &Path) -> Result<Report> {
    ensure!(!output.exists(), "{} already exists", output.display());
    let mut partial = output.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    std::fs::create_dir(&partial).with_context(|| format!("Cannot create {}", partial.display()))?;
    let result = write(logs, &partial, BUFFER_BYTES).and_then(|mut report| {
        std::fs::rename(&partial, output)?;
        for file in &mut report.files { *file = output.join(file.strip_prefix(&partial)?); }
        Ok(report)
    });
    if result.is_err() { let _ = std::fs::remove_dir_all(&partial); }
    result
}

fn write(logs: &[impl AsRef<Path>], folder: &Path, buffer: usize) -> Result<Report> {
    let mut report = Report::default();
    let logs = in_order(logs)?;
    let mut series: Vec<Series> = Vec::new();
    let mut numbers = BTreeMap::new();
    let events = read(&logs, |name| *numbers.entry(name.clone()).or_insert_with(|| {
        series.push(Series { name: name.clone(), candles: BTreeMap::new(), problem: None, ticks: 0, last_us: i64::MIN, late: Vec::new() });
        series.len() - 1
    }))?;
    let mut lost = (0, 0);
    events.each(&mut lost, |number, event| {
        let series = &mut series[number];
        match event.body {
            Body::Open { .. } => {}
            Body::Candle { open, high, low, close, volume } => match minute(&event) {
                Some(start) => {
                    let candle = ([open, high, low, close], volume);
                    if series.candles.insert(start, candle).is_some_and(|earlier| earlier != candle) {
                        series.problem.get_or_insert(format!("Two different candles at {start} ms"));
                    }
                }
                None => { series.problem.get_or_insert("Only whole one-minute candles can be converted".into()); }
            },
            Body::Trade { price, quantity, aggressor } => {
                let time = event.time_ns.div_euclid(1000);
                series.ticks += 1;
                if time < series.last_us { series.late.push((time, price, quantity, aggressor)); }
                series.last_us = series.last_us.max(time);
            }
            Body::Gap => report.gaps.push(Gap { symbol: series.name.1.clone(), start_ns: event.start_ns, end_ns: event.time_ns }),
        }
        Ok(())
    })?;
    (report.lost_events, report.ignored_bytes) = lost;
    report.silent = series.iter().filter(|series| series.ticks == 0 && series.candles.is_empty()).map(|series| series.name.1.clone()).collect();
    report.ticks = series.iter().map(|series| series.ticks).sum();
    if report.ticks > 0 { write_ticks(folder, &logs, &mut series, buffer, &mut report)?; }

    let mut markets: BTreeMap<String, Vec<Series>> = BTreeMap::new();
    for series in series.into_iter().filter(|series| !series.candles.is_empty() || series.problem.is_some()) {
        markets.entry(series.name.0.clone()).or_default().push(series);
    }
    for (_, series) in markets { write_candles(folder, series, &mut report)?; }
    report.files.sort();
    Ok(report)
}

/// Sorts logs by session and event number, whatever order they were given in.
fn in_order(logs: &[impl AsRef<Path>]) -> Result<Vec<PathBuf>> {
    let mut keyed = logs.iter().map(|path| {
        let mut log = LogReader::open(path.as_ref())?;
        Ok((log.session, log.next()?.map_or(0, |event| event.sequence), path.as_ref().to_owned()))
    }).collect::<Result<Vec<_>>>()?;
    keyed.sort();
    Ok(keyed.into_iter().map(|(_, _, path)| path).collect())
}

/// Logs, with the number of each of their instruments in this conversion.
struct Events<'a> { logs: Vec<(&'a PathBuf, Vec<Vec<usize>>)> }

fn read(logs: &[PathBuf], mut number: impl FnMut(&Instrument) -> usize) -> Result<Events<'_>> {
    let logs = logs.iter().map(|path| {
        let numbers = LogReader::open(path)?.markets.iter().map(|(market, symbols)| {
            symbols.iter().map(|symbol| number(&(market.clone(), symbol.clone()))).collect()
        }).collect();
        Ok((path, numbers))
    }).collect::<Result<_>>()?;
    Ok(Events { logs })
}

impl Events<'_> {
    /// Visits every event once. Adds up lost events and ignored bytes.
    fn each(&self, lost: &mut (u64, u64), mut visit: impl FnMut(usize, LiveEvent) -> Result<()>) -> Result<()> {
        let mut last: Option<(u64, u64)> = None;
        for (path, numbers) in &self.logs {
            let mut log = LogReader::open(path)?;
            while let Some(event) = log.next()? {
                if let Some((_, sequence)) = last.filter(|(session, _)| *session == log.session) {
                    // The same log was given twice.
                    if event.sequence <= sequence { continue; }
                    lost.0 += event.sequence - sequence - 1;
                }
                last = Some((log.session, event.sequence));
                let id = event.instrument;
                let number = numbers.get(id.market as usize).and_then(|market| market.get(id.slot as usize)).context("Unknown instrument in log")?;
                visit(*number, event)?;
            }
            lost.1 += log.ignored_bytes;
        }
        Ok(())
    }
}

fn write_ticks(folder: &Path, logs: &[PathBuf], series: &mut [Series], buffer: usize, report: &mut Report) -> Result<()> {
    let numbers: BTreeMap<_, _> = series.iter().enumerate().map(|(number, series)| (series.name.clone(), number)).collect();
    let mut files = series.iter().map(|series| (series.ticks > 0).then(|| Ticks::create(folder, &series.name)).transpose()).collect::<Result<Vec<_>>>()?;
    let mut late = series.iter_mut().map(|series| {
        series.late.sort_by_key(|tick| tick.0);
        std::mem::take(&mut series.late).into_iter().peekable()
    }).collect::<Vec<_>>();
    let mut buffered = 0;
    read(logs, |name| numbers[name])?.each(&mut (0, 0), |number, event| {
        let Body::Trade { price, quantity, aggressor } = event.body else { return Ok(()) };
        let file = files[number].as_mut().context("Log changed during conversion")?;
        let time = event.time_ns.div_euclid(1000);
        // Already in `late`, and written at its proper place.
        if time < file.in_order_us { return Ok(()); }
        file.in_order_us = time;
        let before = file.bytes;
        while let Some(tick) = late[number].next_if(|tick| tick.0 < time) { file.push(tick)?; }
        file.push((time, price, quantity, aggressor))?;
        buffered += file.bytes;
        buffered -= before;
        if buffered > buffer {
            // Write the largest ones, until half of the memory is free.
            let mut order = (0..files.len()).filter(|&number| files[number].is_some()).collect::<Vec<_>>();
            order.sort_by_key(|&number| Reverse(files[number].as_ref().map_or(0, |file| file.bytes)));
            for number in order {
                if buffered <= buffer / 2 { break; }
                let file = files[number].as_mut().expect("Open tick file");
                buffered -= file.bytes;
                file.end_group()?;
                buffered += file.bytes;
            }
        }
        Ok(())
    })?;
    // No late trade is left. One is only late because a newer one came first.
    for file in files.into_iter().flatten() { report.files.push(file.close()?); }
    Ok(())
}

fn minute(event: &LiveEvent) -> Option<i64> {
    let start = event.start_ns.div_euclid(1_000_000);
    (event.start_ns.rem_euclid(1_000_000) == 0 && start.rem_euclid(MINUTE_MS) == 0
        && event.time_ns.checked_sub(event.start_ns) == Some(MINUTE_MS * 1_000_000)).then_some(start)
}

/// First and last minute of each stretch without missing minutes.
fn stretches(candles: &BTreeMap<i64, Candle>) -> Vec<(i64, i64)> {
    let mut stretches: Vec<(i64, i64)> = Vec::new();
    for &start in candles.keys() {
        match stretches.last_mut() {
            Some((_, last)) if *last + MINUTE_MS == start => *last = start,
            _ => stretches.push((start, start)),
        }
    }
    stretches
}

/// The period for which complete instruments hold the most candles together.
fn best_period(instruments: &[Vec<(i64, i64)>]) -> Option<(i64, i64)> {
    let mut starts = instruments.iter().flatten().map(|stretch| stretch.0).collect::<Vec<_>>();
    starts.sort_unstable();
    starts.dedup();
    let mut next = vec![0; instruments.len()];
    let mut best = (0, None);
    let mut ends = Vec::new();
    for first in starts {
        ends.clear();
        for (stretches, next) in instruments.iter().zip(&mut next) {
            while stretches.get(*next).is_some_and(|stretch| stretch.1 < first) { *next += 1; }
            if let Some(stretch) = stretches.get(*next).filter(|stretch| stretch.0 <= first) { ends.push(stretch.1); }
        }
        ends.sort_unstable_by(|a, b| b.cmp(a));
        for (index, &last) in ends.iter().enumerate() {
            let candles = (index as i64 + 1) * ((last - first) / MINUTE_MS + 1);
            if candles > best.0 { best = (candles, Some((first, last))); }
        }
    }
    best.1
}

/// Writes the instruments of one market that cover the whole chosen period.
fn write_candles(folder: &Path, mut series: Vec<Series>, report: &mut Report) -> Result<()> {
    series.retain(|series| {
        let Some(problem) = &series.problem else { return true };
        report.left_out.push((series.name.1.clone(), problem.clone()));
        report.unused_candles += series.candles.len() as u64;
        false
    });
    let covered = series.iter().map(|series| stretches(&series.candles)).collect::<Vec<_>>();
    let Some((first, last)) = best_period(&covered) else { return Ok(()) };
    let minutes = (last - first) / MINUTE_MS + 1;
    for (Series { name, candles, .. }, stretches) in series.into_iter().zip(covered) {
        if !stretches.iter().any(|stretch| stretch.0 <= first && stretch.1 >= last) {
            let mut expected = first;
            let mut missing = 0;
            let after = (last + MINUTE_MS, last + MINUTE_MS);
            for (start, end) in stretches.into_iter().filter(|stretch| stretch.1 >= first && stretch.0 <= last).chain([after]) {
                if start > expected {
                    let minutes = (start - expected) / MINUTE_MS;
                    missing += minutes;
                    report.missing_minutes.push(MissingMinutes { symbol: name.1.clone(), first_ms: expected, minutes });
                }
                expected = end + MINUTE_MS;
            }
            report.left_out.push((name.1, format!("{missing} of {minutes} minutes are missing")));
            report.unused_candles += candles.len() as u64;
            continue;
        }
        let mut file = Table::create(folder, &name, "candles", &[
            ("timestamp_offset_ms", DataType::UInt32), ("open", DataType::Int64), ("high", DataType::Int64),
            ("low", DataType::Int64), ("close", DataType::Int64), ("volume", DataType::UInt64)])?;
        let rows = candles.range(first..=last).map(|(&start, &candle)| (start, candle)).collect::<Vec<_>>();
        for group in rows.chunks(CANDLES_PER_GROUP) {
            let base = group[0].0;
            let price = |index: usize| Arc::new(Int64Array::from_iter_values(group.iter().map(|(_, (prices, _))| prices[index]))) as ArrayRef;
            file.start_group(base)?;
            file.write(vec![Arc::new(UInt32Array::from_iter_values(group.iter().map(|(start, _)| (start - base) as u32))),
                price(0), price(1), price(2), price(3), Arc::new(UInt64Array::from_iter_values(group.iter().map(|(_, (_, volume))| *volume)))])?;
        }
        report.candles += minutes as u64;
        report.unused_candles += candles.len() as u64 - minutes as u64;
        report.files.push(file.close("row_group_bases_ms", &[("bar_interval_ms", MINUTE_MS), ("price_scale", SCALE), ("volume_scale", SCALE)])?);
    }
    Ok(())
}

/// A Parquet file whose row groups store times as offsets from a base.
struct Table { path: PathBuf, writer: ArrowWriter<File>, schema: Arc<Schema>, bases: Vec<i64>, symbol: String }

impl Table {
    fn create(folder: &Path, (market, symbol): &Instrument, kind: &str, columns: &[(&str, DataType)]) -> Result<Self> {
        let folder = folder.join(market).join(kind);
        std::fs::create_dir_all(&folder)?;
        // Not `with_extension`, which would shorten names such as BRK.B.
        let path = folder.join(format!("{symbol}.parquet"));
        let schema = Arc::new(Schema::new(columns.iter().map(|(name, kind)| Field::new(*name, kind.clone(), false)).collect::<Vec<_>>()));
        let properties = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
            .set_dictionary_enabled(false).set_encoding(Encoding::DELTA_BINARY_PACKED).build();
        let file = File::create_new(&path).with_context(|| format!("Cannot create {}", path.display()))?;
        Ok(Self { writer: ArrowWriter::try_new(file, schema.clone(), Some(properties))?, path, schema, bases: Vec::new(), symbol: symbol.clone() })
    }

    fn start_group(&mut self, base: i64) -> Result<()> {
        self.writer.flush()?;
        self.bases.push(base);
        Ok(())
    }

    fn write(&mut self, columns: Vec<ArrayRef>) -> Result<()> {
        Ok(self.writer.write(&RecordBatch::try_new(self.schema.clone(), columns)?)?)
    }

    fn close(mut self, bases: &str, numbers: &[(&str, i64)]) -> Result<PathBuf> {
        let mut note = |key: &str, value: String| self.writer.append_key_value_metadata(KeyValue::new(key.to_owned(), value));
        note("symbol", self.symbol);
        note("source", "live recording".into());
        note(bases, serde_json::to_string(&self.bases)?);
        for (key, value) in numbers { note(key, value.to_string()); }
        self.writer.close()?;
        Ok(self.path)
    }
}

struct Ticks {
    file: Table,
    /// Latest trade that came in order.
    in_order_us: i64,
    group_rows: usize,
    /// Memory in use, as of the last batch.
    bytes: usize,
    offsets: Vec<u32>,
    prices: Vec<i64>,
    quantities: Vec<u64>,
    aggressors: Vec<i8>,
}

impl Ticks {
    fn create(folder: &Path, instrument: &Instrument) -> Result<Self> {
        // `tick_replay` reads the first three. The last one is kept for later use.
        let file = Table::create(folder, instrument, "ticks", &[("offset_us", DataType::UInt32), ("trade_price", DataType::Int64),
            ("trade_qty", DataType::UInt64), ("aggressor", DataType::Int8)])?;
        Ok(Self { file, in_order_us: i64::MIN, group_rows: 0, bytes: 0, offsets: Vec::new(), prices: Vec::new(), quantities: Vec::new(), aggressors: Vec::new() })
    }

    fn push(&mut self, (time_us, price, quantity, aggressor): Tick) -> Result<()> {
        let offset = self.file.bases.last().and_then(|base| u32::try_from(time_us - base).ok())
            .filter(|_| (1..TICKS_PER_GROUP).contains(&self.group_rows));
        let offset = match offset {
            Some(offset) => offset,
            None => {
                self.end_group()?;
                self.file.start_group(time_us)?;
                0
            }
        };
        self.offsets.push(offset);
        self.prices.push(price);
        self.quantities.push(quantity);
        self.aggressors.push(match aggressor { None => 0, Some(Side::Buy) => 1, Some(Side::Sell) => -1 });
        self.group_rows += 1;
        if self.offsets.len() == BATCH { self.write_batch()?; }
        Ok(())
    }

    fn write_batch(&mut self) -> Result<()> {
        if self.offsets.is_empty() { return Ok(()); }
        self.file.write(vec![
            Arc::new(UInt32Array::from(std::mem::take(&mut self.offsets))), Arc::new(Int64Array::from(std::mem::take(&mut self.prices))),
            Arc::new(UInt64Array::from(std::mem::take(&mut self.quantities))), Arc::new(Int8Array::from(std::mem::take(&mut self.aggressors)))])?;
        self.bytes = self.file.writer.memory_size();
        Ok(())
    }

    /// Write everything in memory. The next trade starts a new group.
    fn end_group(&mut self) -> Result<()> {
        self.write_batch()?;
        self.file.writer.flush()?;
        self.group_rows = 0;
        self.bytes = self.file.writer.memory_size();
        Ok(())
    }

    fn close(mut self) -> Result<PathBuf> {
        self.write_batch()?;
        self.file.close("row_group_bases_us", &[("price_scale", SCALE), ("qty_scale", SCALE)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_best_period_matches_trying_every_period() {
        let mut state = 7_u64;
        let mut random = |limit: u64| { state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407); (state >> 33) % limit };
        for case in 0..300 {
            let holes = 2 + case % 9;
            let instruments = (0..1 + random(6)).map(|_| {
                (0..12).filter(|_| random(holes) > 0).map(|minute| (minute * MINUTE_MS, ([1; 4], 1))).collect::<BTreeMap<i64, Candle>>()
            }).collect::<Vec<_>>();
            let size = |first: i64, last: i64| {
                let complete = instruments.iter().filter(|candles| (first..=last).all(|minute| candles.contains_key(&(minute * MINUTE_MS)))).count() as i64;
                complete * (last - first + 1)
            };
            let best = (0..12).flat_map(|first| (first..12).map(move |last| (first, last))).map(|(first, last)| size(first, last)).max().unwrap();
            let chosen = best_period(&instruments.iter().map(stretches).collect::<Vec<_>>());
            assert_eq!(chosen.map_or(0, |(first, last)| size(first / MINUTE_MS, last / MINUTE_MS)), best);
        }
    }

    #[test]
    fn little_memory_gives_smaller_sections_with_the_same_trades() {
        use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
        use crate::{Hub, Recorder, RecorderSettings, WhenFull};
        let base = std::env::temp_dir().join(format!("live-sections-{}", std::process::id()));
        std::fs::create_dir(&base).unwrap();
        let registry = MarketRegistry::new(vec![MarketDefinition::new("T", (0..5).map(|i| format!("S{i}")).collect()).unwrap()]).unwrap();
        let mut hub = Hub::new(&registry);
        let inbox = hub.queue("recorder", 1024, WhenFull::Wait).unwrap();
        let recorder = Recorder::start(&base, &registry, inbox, RecorderSettings { convert: false, ..Default::default() }).unwrap();
        for step in 0..60_000_i64 {
            hub.publish(&[LiveEvent::trade(InstrumentId::new(0, (step % 4) as u32), 1000 * step, 1 + step * 7919 % 1009, step as u64, None)]).unwrap();
        }
        drop(hub);
        let logs = recorder.finish().unwrap().logs;
        assert!(logs[0].to_string_lossy().ends_with(".log.zst"));
        let read = |buffer: usize, name: &str| {
            let folder = base.join(name);
            std::fs::create_dir(&folder).unwrap();
            let report = write(&logs, &folder, buffer).unwrap();
            assert_eq!((report.ticks, report.silent.as_slice()), (60_000, ["S4".to_owned()].as_slice()));
            let groups = report.files.iter().map(|file| {
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(File::open(file).unwrap()).unwrap().metadata().num_row_groups()
            }).sum::<usize>();
            let ticks = tick_replay::Ticks::open(&report.files, i64::MIN..i64::MAX, 512).unwrap()
                .map(|tick| { let tick = tick.unwrap(); (tick.instrument, tick.trade.timestamp_ns, tick.trade.price, tick.trade.quantity) }).collect::<Vec<_>>();
            (groups, ticks)
        };
        let (large, small) = (read(BUFFER_BYTES, "large"), read(1, "small"));
        assert_eq!(large.0, 4);
        assert!(small.0 >= 28, "{}", small.0);
        assert!(large.1 == small.1 && large.1.len() == 60_000);
        std::fs::remove_dir_all(&base).unwrap();
    }
}
