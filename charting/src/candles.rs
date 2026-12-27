//! The dataset stores minute opening times as a row-group base plus a u32 offset.
//! Select rows on that grid, then verify the stored offsets during decoding.
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, Int64Array, UInt32Array, UInt64Array};
use backtest_engine::history::Bar;
use chrono::NaiveDate;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

pub const INTERVAL_NS: i64 = 60_000_000_000;
pub const INTERVAL_MS: i64 = INTERVAL_NS / 1_000_000;
const PRICE_SCALE: f64 = 100_000_000.0;
pub const CHUNK: usize = 2048;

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

pub struct Source {
    path: PathBuf,
    pub modified: SystemTime,
    metadata: ArrowReaderMetadata,
    // Absolute first row and opening time of each group.
    groups: Vec<(usize, i64)>,
    offset: usize,
    pub first_ms: i64,
    pub rows: usize,
}

impl Source {
    pub fn open(path: &Path, (start, end): (i64, i64)) -> Result<Self> {
        let mut file = File::open(path)?;
        let modified = file.metadata()?.modified()?;
        let metadata = ArrowReaderMetadata::load(&mut file, Default::default())?;
        let footer = metadata.schema().metadata();
        ensure!(footer.get("bar_interval_ms").map(String::as_str) == Some("60000"), "Expected one-minute candles");
        let bases: Vec<i64> = serde_json::from_str(footer.get("row_group_bases_ms").context("Missing row-group bases")?)?;
        ensure!(bases.len() == metadata.metadata().num_row_groups(), "Invalid row-group metadata");
        let first = *bases.first().context("Empty instrument")?;
        ensure!(first.rem_euclid(INTERVAL_MS) == 0, "Expected UTC minute boundaries");
        let mut groups = Vec::new();
        let mut total = 0;
        for (index, base) in bases.into_iter().enumerate() {
            let rows = metadata.metadata().row_group(index).num_rows();
            ensure!(rows > 0 && first.checked_add(total * INTERVAL_MS) == Some(base), "Invalid minute grid");
            groups.push((usize::try_from(total)?, base));
            total = total.checked_add(rows).context("Invalid candle count")?;
            ensure!(total <= i64::MAX / INTERVAL_MS, "Candle history too large");
        }
        // Clamp both bounds to the file's coverage before doing any allocations.
        let row = |time: i64| time.saturating_sub(first).div_euclid(INTERVAL_MS).clamp(0, total) as usize;
        let offset = row(start);
        let rows = row(end) - offset;
        ensure!(rows > 0, "No candles in requested UTC date range");
        let first_ms = first.checked_add(offset as i64 * INTERVAL_MS).context("Invalid start timestamp")?;
        first_ms.checked_add(rows as i64 * INTERVAL_MS).and_then(|ms| ms.checked_mul(1_000_000))
            .context("Invalid final timestamp")?;
        first_ms.checked_mul(1_000_000).context("Invalid first timestamp")?;
        Ok(Self { path: path.to_owned(), modified, metadata, groups, offset, first_ms, rows })
    }

    /// Heap retained with a stored run, mostly the decoded Parquet footer.
    pub fn allocated_bytes(&self) -> usize {
        let schema = self.metadata.schema();
        self.metadata.metadata().memory_size() + schema.fields().size()
            + schema.metadata().iter().map(|(key, value)| key.capacity() + value.capacity()).sum::<usize>()
            + self.groups.capacity() * size_of::<(usize, i64)>() + self.path.capacity()
    }

    pub fn time_ms(&self, row: usize) -> i64 { self.first_ms + row as i64 * INTERVAL_MS }

    // Use independent file positions for concurrent chart requests and replay workers.
    pub fn stream(&self, start: usize, end: usize) -> Result<Stream<'_>> {
        ensure!(start < end && end <= self.rows, "Invalid candle window");
        let file = File::open(&self.path)?;
        ensure!(file.metadata()?.modified()? == self.modified, "Candle file changed. Run the backtest again");
        let absolute = self.offset + start;
        let group = self.groups.partition_point(|&(row, _)| row <= absolute) - 1;
        let stop = self.groups.partition_point(|&(row, _)| row < self.offset + end);
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.metadata.clone())
            .with_row_groups((group..stop).collect())
            .with_offset(absolute - self.groups[group].0)
            .with_limit(end - start)
            .with_batch_size(CHUNK.min(end - start))
            .build()?;
        Ok(Stream { source: self, reader, group, row: start, end })
    }

    pub fn page(&self, start: usize, end: usize) -> Result<Vec<Bar>> {
        let mut stream = self.stream(start, end)?;
        let mut bars = Vec::with_capacity(end - start);
        while bars.len() < end - start { stream.read_batch(&mut bars)?; }
        Ok(bars)
    }

    pub fn close(&self, row: usize) -> Result<f64> { Ok(self.page(row, row + 1)?[0].close) }
}

pub struct Stream<'a> {
    source: &'a Source,
    reader: ParquetRecordBatchReader,
    group: usize,
    row: usize,
    end: usize,
}

impl Stream<'_> {
    fn read_batch(&mut self, bars: &mut Vec<Bar>) -> Result<()> {
        let batch = self.reader.next().context("Incomplete candle window")??;
        ensure!(batch.num_rows() > 0 && batch.num_rows() <= self.end - self.row, "Invalid candle batch length");
        ensure!(batch.num_columns() >= 6 && batch.columns()[..6].iter().all(|c| c.null_count() == 0), "Missing candle data");
        let offsets = batch.column(0).as_any().downcast_ref::<UInt32Array>().context("Invalid timestamp offsets")?;
        let prices = (1..=4).map(|index| batch.column(index).as_any().downcast_ref::<Int64Array>().context("Invalid price column"))
            .collect::<Result<Vec<_>>>()?;
        let volume = batch.column(5).as_any().downcast_ref::<UInt64Array>().context("Invalid volume column")?;
        for i in 0..batch.num_rows() {
            let absolute = self.source.offset + self.row;
            if self.source.groups.get(self.group + 1).is_some_and(|&(row, _)| row == absolute) {
                self.group += 1;
            }
            let opening = self.source.time_ms(self.row);
            ensure!(self.source.groups[self.group].1.checked_add(i64::from(offsets.value(i))) == Some(opening),
                "Expected contiguous minute candles at {opening} ms");
            bars.push(Bar {
                timestamp_ns: (opening + INTERVAL_MS) * 1_000_000,
                open: prices[0].value(i) as f64 / PRICE_SCALE,
                high: prices[1].value(i) as f64 / PRICE_SCALE,
                low: prices[2].value(i) as f64 / PRICE_SCALE,
                close: prices[3].value(i) as f64 / PRICE_SCALE,
                volume: volume.value(i) as f64 / PRICE_SCALE,
            });
            self.row += 1;
        }
        Ok(())
    }

    pub fn next_chunk(&mut self, bars: &mut Vec<Bar>) -> Result<()> {
        bars.clear();
        let expected = CHUNK.min(self.end - self.row);
        self.read_batch(bars)?;
        ensure!(bars.len() == expected, "Unexpected Parquet batch length");
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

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
    fn replay_and_chart_pages_share_a_clipped_minute_grid() -> Result<()> {
        let path = std::env::temp_dir().join(format!("candle-window-{}-{}.parquet",
            std::process::id(), std::time::SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_nanos()));
        let mut writer = None;
        // The selection begins and ends inside groups, with a base reset
        // partway through the first full batch. Outside rows have invalid offsets.
        for (start, stop) in [(0, 1800), (1800, 4500)] {
            let offsets = (start..stop).map(|row| {
                if (1440..4320).contains(&row) { (row - start) * 60_000 } else { 1 }
            }).collect::<Vec<u32>>();
            let mut columns = vec![("offset", Arc::new(UInt32Array::from(offsets)) as ArrayRef)];
            for name in ["open", "high", "low", "close"] {
                let values = (start..stop).map(|i| i64::from(i) * 100_000_000).collect::<Vec<_>>();
                columns.push((name, Arc::new(Int64Array::from(values))));
            }
            columns.push(("volume", Arc::new(UInt64Array::from(vec![1; (stop - start) as usize]))));
            let mut batch = RecordBatch::try_from_iter(columns)?;
            batch.schema_metadata_mut().insert("bar_interval_ms", "60000".to_string());
            batch.schema_metadata_mut().insert("row_group_bases_ms", "[0,108000000]".to_string());
            if writer.is_none() {
                writer = Some(ArrowWriter::try_new(File::create_new(&path)?, batch.schema(), None)?);
            }
            let output = writer.as_mut().unwrap();
            output.write(&batch)?;
            output.flush()?;
        }
        writer.unwrap().close()?;
        let source = Source::open(&path, bounds("1970-01-02", "1970-01-03")?)?;
        assert_eq!(source.rows, 2880);
        assert!(Source::open(&path, bounds("1970-01-05", "")?).is_err());
        let mut stream = source.stream(0, source.rows)?;
        let mut bars = Vec::new();
        stream.next_chunk(&mut bars)?;
        assert_eq!(bars.len(), CHUNK);
        assert_eq!(bars[0].timestamp_ns, 86_460_000_000_000);
        assert_eq!(bars[360].open, 1800.0);
        stream.next_chunk(&mut bars)?;
        assert_eq!(bars.len(), 2880 - CHUNK);
        assert_eq!(bars.last().unwrap().close, 4319.0);
        let page = source.page(359, 361)?;
        assert_eq!((page[0].open, page[1].open), (1799.0, 1800.0));
        assert!(source.page(2879, 2881).is_err());
        assert!(Source::open(&path, bounds("", "")?)?.page(0, 1).is_err());
        drop(stream);
        std::fs::remove_file(path)?;
        Ok(())
    }
}
