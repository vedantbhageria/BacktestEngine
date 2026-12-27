//! One-minute candles. A row group stores opening times as one base plus a u32
//! offset. Rows are selected on that grid, and the offsets are checked while decoding.

use anyhow::{Context, Result, ensure};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::DataType;
use backtest_engine::history::Bar;
use chrono::NaiveDate;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;
use crate::table::Table;
use crate::{Kind, SCALE};

pub const INTERVAL_MS: i64 = 60_000;
pub const INTERVAL_NS: i64 = INTERVAL_MS * 1_000_000;
pub const CHUNK: usize = 2048;

/// A candle as it is stored: the open, high, low and close, and the volume, in 1/SCALE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candle { pub open_ms: i64, pub prices: [i64; 4], pub volume: u64 }

/// Writes candles that follow each other without a gap, one file per month.
pub fn write(market: &Path, symbol: &str, source: &str, candles: &[Candle]) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut rest = candles;
    while let Some(first) = rest.first() {
        let path = Kind::Candles.file(market, symbol, first.open_ms)?;
        let end = Kind::Candles.period(&path)?.1;
        let (month, later) = rest.split_at(rest.partition_point(|candle| candle.open_ms < end));
        rest = later;
        let on_grid = month.iter().enumerate().all(|(row, candle)| candle.open_ms == first.open_ms + row as i64 * INTERVAL_MS);
        ensure!(on_grid && first.open_ms.rem_euclid(INTERVAL_MS) == 0, "{symbol} has missing or repeated minutes");
        let mut file = Table::create(path, &[("timestamp_offset_ms", DataType::UInt32), ("open", DataType::Int64), ("high", DataType::Int64),
            ("low", DataType::Int64), ("close", DataType::Int64), ("volume", DataType::UInt64)])?;
        file.start_group(first.open_ms)?;
        let price = |index: usize| Arc::new(Int64Array::from_iter_values(month.iter().map(|candle| candle.prices[index]))) as ArrayRef;
        file.write(vec![Arc::new(UInt32Array::from_iter_values(month.iter().map(|candle| (candle.open_ms - first.open_ms) as u32))),
            price(0), price(1), price(2), price(3), Arc::new(UInt64Array::from_iter_values(month.iter().map(|candle| candle.volume)))])?;
        let (interval, scale) = (INTERVAL_MS.to_string(), SCALE.to_string());
        files.push(file.close("row_group_bases_ms", &[("symbol", symbol), ("source", source), ("bar_interval_ms", &interval),
            ("timestamp_convention", "bar open; UTC; epoch_ms = row_group_base_ms + timestamp_offset_ms"),
            ("price_scale", &scale), ("volume_scale", &scale), ("volume_unit", "base asset")])?);
    }
    Ok(files)
}

/// The times between two UTC dates, both included, as [start, end). Empty means no limit.
pub fn bounds(start: &str, end: &str) -> Result<(i64, i64)> {
    fn midnight(value: &str, through: bool) -> Result<i64> {
        ensure!(value.len() == 10, "Expected UTC date in YYYY-MM-DD format");
        let date = NaiveDate::parse_from_str(value, "%Y-%m-%d").context("Invalid UTC date")?;
        let date = if through { date.succ_opt().context("Invalid end date")? } else { date };
        Ok(date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis())
    }
    let start = if start.is_empty() { i64::MIN } else { midnight(start, false)? };
    let end = if end.is_empty() { i64::MAX } else { midnight(end, true)? };
    ensure!(start < end, "Start date must be on or before end date");
    Ok((start, end))
}

struct Part { path: PathBuf, modified: SystemTime, metadata: ArrowReaderMetadata }

/// `row` counts from the first candle of the first file.
struct Group { row: usize, base: i64, part: usize, index: usize }

/// The candles of one instrument in a period, from as many files as it takes.
pub struct Source { parts: Vec<Part>, groups: Vec<Group>, offset: usize, pub first_ms: i64, pub rows: usize }

impl Source {
    /// `files` are in order. Those outside the period are not opened.
    pub fn open(files: &[PathBuf], (start, end): (i64, i64)) -> Result<Self> {
        let (mut parts, mut groups) = (Vec::<Part>::new(), Vec::<Group>::new());
        let (mut total, mut first) = (0_i64, 0);
        for path in files {
            let period = Kind::Candles.period(path)?;
            if period.1 <= start || period.0 >= end { continue; }
            let part = Part::open(path).with_context(|| format!("Cannot use {}", path.display()))?;
            for (index, base) in part.bases()?.into_iter().enumerate() {
                let rows = part.metadata.metadata().row_group(index).num_rows();
                if groups.is_empty() { first = base; }
                ensure!(rows > 0 && base.rem_euclid(INTERVAL_MS) == 0, "Invalid times in {}", path.display());
                ensure!(base >= period.0 && base.checked_add(rows.saturating_mul(INTERVAL_MS)).is_some_and(|end| end <= period.1),
                    "{} holds candles of another month", path.display());
                let expected = first + total * INTERVAL_MS;
                ensure!(base == expected, "{} minutes are {} before {}", (base - expected).abs() / INTERVAL_MS,
                    if base > expected { "missing" } else { "repeated" }, path.display());
                groups.push(Group { row: usize::try_from(total)?, base, part: parts.len(), index });
                total += rows;
            }
            parts.push(part);
        }
        let row = |time: i64| time.saturating_sub(first).div_euclid(INTERVAL_MS).clamp(0, total) as usize;
        let offset = row(start);
        let rows = row(end) - offset;
        ensure!(rows > 0, "No candles in requested UTC date range");
        Ok(Self { parts, groups, offset, first_ms: first + offset as i64 * INTERVAL_MS, rows })
    }

    /// The name of each file in use, and when it was last changed.
    pub fn files(&self) -> impl Iterator<Item = (String, SystemTime)> {
        self.parts.iter().map(|part| (part.path.file_stem().unwrap_or_default().to_string_lossy().into_owned(), part.modified))
    }

    /// Heap retained with a stored run, mostly the decoded Parquet footers.
    pub fn allocated_bytes(&self) -> usize {
        self.groups.capacity() * size_of::<Group>() + self.parts.capacity() * size_of::<Part>() + self.parts.iter().map(|part| {
            let schema = part.metadata.schema();
            part.metadata.metadata().memory_size() + schema.fields().size() + part.path.capacity()
                + schema.metadata().iter().map(|(key, value)| key.capacity() + value.capacity()).sum::<usize>()
        }).sum::<usize>()
    }

    pub fn time_ms(&self, row: usize) -> i64 { self.first_ms + row as i64 * INTERVAL_MS }

    /// Each stream has its own file position, for concurrent charts and replays.
    pub fn stream(&self, start: usize, end: usize) -> Result<Stream<'_>> {
        ensure!(start < end && end <= self.rows, "Invalid candle window");
        let group = self.groups.partition_point(|group| group.row <= self.offset + start) - 1;
        let mut stream = Stream { source: self, reader: None, batch: None, group, row: start, end };
        stream.open_part()?;
        Ok(stream)
    }

    pub fn page(&self, start: usize, end: usize) -> Result<Vec<Bar>> {
        let mut bars = Vec::with_capacity(end.saturating_sub(start));
        self.stream(start, end)?.read(&mut bars, end - start)?;
        Ok(bars)
    }

    pub fn close(&self, row: usize) -> Result<f64> { Ok(self.page(row, row + 1)?[0].close) }
}

impl Part {
    fn open(path: &Path) -> Result<Self> {
        let mut file = File::open(path)?;
        let modified = file.metadata()?.modified()?;
        let part = Self { path: path.to_owned(), modified, metadata: ArrowReaderMetadata::load(&mut file, Default::default())? };
        ensure!(part.note("bar_interval_ms") == Some("60000"), "Expected one-minute candles");
        ensure!(part.bases()?.len() == part.metadata.metadata().num_row_groups(), "Invalid row-group metadata");
        Ok(part)
    }

    fn note(&self, name: &str) -> Option<&str> { self.metadata.schema().metadata().get(name).map(String::as_str) }
    fn bases(&self) -> Result<Vec<i64>> { Ok(serde_json::from_str(self.note("row_group_bases_ms").context("Missing row-group bases")?)?) }
}

pub struct Stream<'a> {
    source: &'a Source,
    reader: Option<ParquetRecordBatchReader>,
    /// Decoded rows that were not handed out yet, when a file ended inside a chunk.
    batch: Option<(RecordBatch, Range<usize>)>,
    group: usize,
    row: usize,
    end: usize,
}

impl Stream<'_> {
    /// Opens the file that holds the next row.
    fn open_part(&mut self) -> Result<()> {
        let groups = &self.source.groups;
        let Group { part, row, .. } = groups[self.group];
        let next = self.source.offset + self.row;
        let wanted = groups[self.group..].iter().take_while(|group| group.part == part && group.row < self.source.offset + self.end);
        let wanted = wanted.map(|group| group.index).collect::<Vec<_>>();
        let part = &self.source.parts[part];
        let file = File::open(&part.path)?;
        ensure!(file.metadata()?.modified()? == part.modified, "Candle file changed. Run the backtest again");
        let rows = self.end - self.row;
        self.reader = Some(ParquetRecordBatchReaderBuilder::new_with_metadata(file, part.metadata.clone())
            .with_row_groups(wanted).with_offset(next - row).with_limit(rows).with_batch_size(CHUNK.min(rows)).build()?);
        Ok(())
    }

    fn read(&mut self, bars: &mut Vec<Bar>, mut count: usize) -> Result<()> {
        while count > 0 {
            let (batch, left) = match self.batch.take() {
                Some(decoded) => decoded,
                None => {
                    let groups = &self.source.groups;
                    // The previous batch ended with the last row of its file.
                    let next = groups.partition_point(|group| group.row <= self.source.offset + self.row) - 1;
                    if groups[next].part != groups[self.group].part { self.group = next; self.open_part()?; }
                    let batch = self.reader.as_mut().and_then(Iterator::next).context("Incomplete candle window")??;
                    ensure!(batch.num_rows() > 0 && batch.num_rows() <= self.end - self.row, "Invalid candle batch length");
                    ensure!(batch.num_columns() >= 6 && batch.columns()[..6].iter().all(|c| c.null_count() == 0), "Missing candle data");
                    let rows = batch.num_rows();
                    (batch, 0..rows)
                }
            };
            let taken = left.start..left.end.min(left.start + count);
            self.decode(&batch, taken.clone(), bars)?;
            count -= taken.len();
            if taken.end < left.end { self.batch = Some((batch, taken.end..left.end)); }
        }
        Ok(())
    }

    fn decode(&mut self, batch: &RecordBatch, rows: Range<usize>, bars: &mut Vec<Bar>) -> Result<()> {
        let offsets = batch.column(0).as_any().downcast_ref::<UInt32Array>().context("Invalid timestamp offsets")?;
        let prices = (1..=4).map(|index| batch.column(index).as_any().downcast_ref::<Int64Array>().context("Invalid price column"))
            .collect::<Result<Vec<_>>>()?;
        let volume = batch.column(5).as_any().downcast_ref::<UInt64Array>().context("Invalid volume column")?;
        let scale = SCALE as f64;
        for i in rows {
            if self.source.groups.get(self.group + 1).is_some_and(|group| group.row == self.source.offset + self.row) { self.group += 1; }
            let opening = self.source.time_ms(self.row);
            ensure!(self.source.groups[self.group].base + i64::from(offsets.value(i)) == opening, "Expected contiguous minute candles at {opening} ms");
            bars.push(Bar {
                timestamp_ns: (opening + INTERVAL_MS) * 1_000_000,
                open: prices[0].value(i) as f64 / scale, high: prices[1].value(i) as f64 / scale,
                low: prices[2].value(i) as f64 / scale, close: prices[3].value(i) as f64 / scale,
                volume: volume.value(i) as f64 / scale,
            });
            self.row += 1;
        }
        Ok(())
    }

    /// Always gives CHUNK candles, except at the end.
    pub fn next_chunk(&mut self, bars: &mut Vec<Bar>) -> Result<()> {
        bars.clear();
        ensure!(self.row < self.end, "Incomplete candle window");
        self.read(bars, CHUNK.min(self.end - self.row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 1440;

    struct Folder(PathBuf);
    impl Folder {
        fn new(name: &str) -> Self {
            let folder = std::env::temp_dir().join(format!("candles-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&folder);
            Self(folder)
        }
        fn files(&self) -> Result<Vec<PathBuf>> { Ok(Kind::Candles.instruments(&self.0)?.remove("A").unwrap()) }
    }
    impl Drop for Folder { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }

    /// The close is the number of the minute since 1970.
    fn candles(minutes: Range<i64>) -> Vec<Candle> {
        minutes.map(|minute| Candle { open_ms: minute * INTERVAL_MS, prices: [minute + 1, minute + 3, minute, minute + 2].map(|price| price * SCALE), volume: 7 }).collect()
    }

    #[test]
    fn inclusive_dates_and_invalid_windows() {
        assert_eq!(bounds("1970-01-01", "1970-01-01").unwrap(), (0, 86_400_000));
        assert_eq!(bounds("", "1970-01-01").unwrap(), (i64::MIN, 86_400_000));
        assert_eq!(bounds("1970-01-01", "").unwrap(), (0, i64::MAX));
        assert!(bounds("2026-12-02", "2026-12-01").is_err());
        assert!(bounds("2026-02-29", "").is_err());
        assert!(bounds("bad", "").is_err());
    }

    #[test]
    fn months_join_into_one_stream_of_whole_chunks() -> Result<()> {
        let folder = Folder::new("join");
        // From 20 January 1970 to 3 March: three files.
        let all = 19 * DAY + 77..61 * DAY + 5;
        let written = write(&folder.0, "A", "test", &candles(all.clone()))?;
        let files = folder.files()?;
        assert!(written == files && files.len() == 3);
        let first = |bar: &Bar| bar.open as i64 - 1;
        for (dates, expected) in [
            (("", ""), all.clone()), (("1970-01-31", "1970-03-01"), 30 * DAY..60 * DAY), (("1970-02-03", "1970-02-04"), 33 * DAY..35 * DAY),
            (("1970-02-01", "1970-02-28"), 31 * DAY..59 * DAY), (("1970-03-01", ""), 59 * DAY..all.end),
        ] {
            let source = Source::open(&files, bounds(dates.0, dates.1)?)?;
            assert_eq!((source.first_ms, source.rows), (expected.start * INTERVAL_MS, (expected.end - expected.start) as usize), "{dates:?}");
            let (mut stream, mut bars, mut minute) = (source.stream(0, source.rows)?, Vec::new(), expected.start);
            while minute < expected.end {
                stream.next_chunk(&mut bars)?;
                assert_eq!(bars.len(), CHUNK.min((expected.end - minute) as usize));
                for bar in &bars {
                    assert_eq!((bar.timestamp_ns, first(bar), bar.high, bar.low, bar.close, bar.volume),
                        ((minute + 1) * INTERVAL_NS, minute, minute as f64 + 3.0, minute as f64, minute as f64 + 2.0, 7.0 / SCALE as f64));
                    minute += 1;
                }
            }
            assert!(stream.next_chunk(&mut bars).is_err());
        }
        // Only the files of the period are opened.
        let source = Source::open(&files, bounds("1970-02-03", "1970-02-04")?)?;
        assert_eq!(source.files().map(|file| file.0).collect::<Vec<_>>(), ["1970-02"]);
        assert!(Source::open(&files, bounds("1970-05-01", "")?).is_err());
        // Pages across the end of January.
        let source = Source::open(&files, bounds("", "")?)?;
        let border = (31 * DAY - all.start) as usize;
        for (start, end) in [(border - 1, border + 1), (border, border + 1), (border - 1, border), (0, 1), (source.rows - 1, source.rows), (border - 5000, border + 5000)] {
            let page = source.page(start, end)?;
            assert_eq!((page.len(), first(&page[0]), first(page.last().unwrap())), (end - start, all.start + start as i64, all.start + end as i64 - 1));
        }
        assert!(source.page(5, source.rows + 1).is_err() && source.page(5, 5).is_err());
        Ok(())
    }

    #[test]
    fn sections_of_a_file_join_and_wrong_times_are_found() -> Result<()> {
        let folder = Folder::new("sections");
        let path = Kind::Candles.file(&folder.0, "A", 0)?;
        let columns = [("time", DataType::UInt32), ("open", DataType::Int64), ("high", DataType::Int64), ("low", DataType::Int64), ("close", DataType::Int64), ("volume", DataType::UInt64)];
        let mut file = Table::create(path.clone(), &columns)?;
        // The second day is correct, and in two sections. The others are not.
        for (start, end) in [(0, 1800), (1800, 4500)] {
            file.start_group(start * INTERVAL_MS)?;
            let price = || Arc::new(Int64Array::from_iter_values((start..end).map(|minute| minute * SCALE))) as ArrayRef;
            let offset = |minute| if (1440..2880).contains(&minute) { ((minute - start) * INTERVAL_MS) as u32 } else { 1 };
            file.write(vec![Arc::new(UInt32Array::from_iter_values((start..end).map(offset))), price(), price(), price(), price(),
                Arc::new(UInt64Array::from(vec![1; (end - start) as usize]))])?;
        }
        file.close("row_group_bases_ms", &[("bar_interval_ms", "60000")])?;
        let source = Source::open(&[path.clone()], bounds("1970-01-02", "1970-01-02")?)?;
        let page = source.page(0, source.rows)?;
        assert_eq!((page.len(), page[0].open, page[360].close, page[1439].timestamp_ns), (1440, 1440.0, 1800.0, 2880 * INTERVAL_NS));
        let whole = Source::open(&[path], bounds("", "")?)?;
        assert!(whole.page(0, 1).is_err() && whole.page(1440, 2880).is_ok() && whole.page(1440, 2881).is_err());
        Ok(())
    }

    #[test]
    fn problems_in_files_are_explained() -> Result<()> {
        let folder = Folder::new("problems");
        write(&folder.0, "A", "test", &candles(19 * DAY..61 * DAY))?;
        let files = folder.files()?;
        let error = |files: &[PathBuf]| format!("{:#}", Source::open(files, (i64::MIN, i64::MAX)).err().unwrap());
        assert!(error(&[files[0].clone(), files[2].clone()]).starts_with("40320 minutes are missing before"));
        // Whoever asks for March alone does not need February.
        assert!(Source::open(&[files[0].clone(), files[2].clone()], bounds("1970-03-01", "")?).is_ok());
        let source = Source::open(&files, (i64::MIN, i64::MAX))?;
        File::options().write(true).open(&files[1])?.set_modified(SystemTime::now() + std::time::Duration::from_secs(5))?;
        assert!(source.page(0, 10).is_ok() && source.page(0, source.rows).is_err());
        let wrong = files[2].with_file_name("1970-04.parquet");
        std::fs::rename(&files[2], &wrong)?;
        assert!(error(&[wrong.clone()]).contains("another month"));
        std::fs::rename(&wrong, wrong.with_file_name("march.parquet"))?;
        assert!(format!("{:#}", folder.files().unwrap_err()).contains("not named after a month"));
        // Never replaces a file, and never writes a gap.
        assert!(write(&folder.0, "A", "test", &candles(19 * DAY..19 * DAY + 1)).is_err());
        let mut gap = candles(0..10);
        gap.remove(4);
        assert!(write(&folder.0, "B", "test", &gap).is_err());
        assert!(!Kind::Candles.file(&folder.0, "B", 0)?.exists());
        Ok(())
    }
}
