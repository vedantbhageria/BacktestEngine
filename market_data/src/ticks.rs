//! Trades with microsecond times, one file per UTC day.

use std::{fs::File, path::{Path, PathBuf}, ops::Range, sync::Arc, vec::IntoIter};
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, Int8Array, Int64Array, UInt32Array, UInt64Array};
use arrow_schema::DataType;
use backtest_engine::market::Trade;
use backtest_engine::order::Side;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
};
use parquet::file::statistics::Statistics;
use crate::table::Table;
use crate::{Kind, SCALE};

const BATCH: usize = 2048;
const ROWS_PER_GROUP: usize = 1_000_000;

/// Time in microseconds, price and quantity in 1/SCALE, and who crossed the spread.
pub type Tick = (i64, i64, u64, Option<Side>);

/// Writes the trades of one instrument, which must be in order of time.
pub struct Writer {
    market: PathBuf,
    symbol: String,
    source: String,
    /// The open file, and the time in milliseconds at which it ends.
    file: Option<(Table, i64)>,
    done: Vec<PathBuf>,
    group_rows: usize,
    waiting: Vec<Tick>,
    /// Memory in use, as of the last batch.
    pub bytes: usize,
}

impl Writer {
    pub fn new(market: &Path, symbol: &str, source: &str) -> Self {
        Self { market: market.to_owned(), symbol: symbol.into(), source: source.into(), file: None, done: Vec::new(), group_rows: 0, waiting: Vec::new(), bytes: 0 }
    }

    pub fn push(&mut self, tick: Tick) -> Result<()> {
        let time_ms = tick.0.div_euclid(1000);
        if self.file.as_ref().is_none_or(|(_, end)| time_ms >= *end) {
            self.close_file()?;
            let path = Kind::Ticks.file(&self.market, &self.symbol, time_ms)?;
            let end = Kind::Ticks.period(&path)?.1;
            // The reader needs the first three. The last one is kept for later use.
            self.file = Some((Table::create(path, &[("offset_us", DataType::UInt32), ("trade_price", DataType::Int64),
                ("trade_qty", DataType::UInt64), ("aggressor", DataType::Int8)])?, end));
        }
        let fits = |base: i64| u32::try_from(tick.0 - base).is_ok();
        if !(1..ROWS_PER_GROUP).contains(&self.group_rows) || !self.table().base().is_some_and(fits) {
            self.end_group()?;
            self.table().start_group(tick.0)?;
        }
        self.waiting.push(tick);
        self.group_rows += 1;
        if self.waiting.len() == BATCH { self.write_batch()?; }
        Ok(())
    }

    fn table(&mut self) -> &mut Table { &mut self.file.as_mut().expect("Open tick file").0 }

    fn write_batch(&mut self) -> Result<()> {
        if self.waiting.is_empty() { return Ok(()); }
        let ticks = std::mem::take(&mut self.waiting);
        let table = self.table();
        let base = table.base().context("No row group")?;
        table.write(vec![
            Arc::new(UInt32Array::from_iter_values(ticks.iter().map(|tick| (tick.0 - base) as u32))),
            Arc::new(Int64Array::from_iter_values(ticks.iter().map(|tick| tick.1))), Arc::new(UInt64Array::from_iter_values(ticks.iter().map(|tick| tick.2))),
            Arc::new(Int8Array::from_iter_values(ticks.iter().map(|tick| match tick.3 { None => 0, Some(Side::Buy) => 1, Some(Side::Sell) => -1 })))])?;
        self.bytes = self.table().memory();
        Ok(())
    }

    /// Writes everything in memory. The next trade starts a new group.
    pub fn end_group(&mut self) -> Result<()> {
        if self.file.is_none() { return Ok(()); }
        self.write_batch()?;
        self.table().end_group()?;
        self.group_rows = 0;
        self.bytes = self.table().memory();
        Ok(())
    }

    fn close_file(&mut self) -> Result<()> {
        self.end_group()?;
        let Some((table, _)) = self.file.take() else { return Ok(()) };
        let scale = SCALE.to_string();
        self.done.push(table.close("row_group_bases_us", &[("symbol", &self.symbol), ("source", &self.source), ("price_scale", &scale), ("qty_scale", &scale)])?);
        self.bytes = 0;
        Ok(())
    }

    pub fn close(mut self) -> Result<Vec<PathBuf>> { self.close_file()?; Ok(self.done) }
}

/// Reads the files of one instrument, one after the other.
pub struct Reader { files: IntoIter<PathBuf>, open: Option<FileReader>, previous: Option<i64>, range: Range<i64>, rows: usize }

impl Reader {
    /// Selects [start, end) in Unix microseconds. The files are in order of time.
    pub fn open(files: &[PathBuf], range: Range<i64>, rows: usize) -> Result<Self> {
        ensure!(!files.is_empty(), "An instrument has no tick files");
        let mut reader = Self { files: files.to_vec().into_iter(), open: None, previous: None, range, rows };
        reader.open_next()?;
        Ok(reader)
    }

    fn open_next(&mut self) -> Result<()> {
        self.open = self.files.next().map(|path| {
            FileReader::open(&path, &self.range, self.rows).with_context(|| format!("Opening {}", path.display()))
        }).transpose()?;
        Ok(())
    }

    /// Empty at the end.
    pub fn next_batch(&mut self) -> Result<Vec<Trade>> {
        while let Some(file) = &mut self.open {
            let trades = file.next_batch(&self.range, &mut self.previous)?;
            if !trades.is_empty() { return Ok(trades); }
            self.open_next()?;
        }
        Ok(Vec::new())
    }
}

struct FileReader {
    file: File,
    metadata: ArrowReaderMetadata,
    groups: IntoIter<(usize, i64)>,
    active: Option<ParquetRecordBatchReader>,
    base: i64,
    rows: usize,
    price_scale: f64,
    qty_scale: f64,
}

impl FileReader {
    fn open(path: &Path, range: &Range<i64>, rows: usize) -> Result<Self> {
        let mut file = File::open(path)?;
        let metadata = ArrowReaderMetadata::load(&mut file, Default::default())?;
        let schema = metadata.schema();
        let columns = [
            ("offset_us", DataType::UInt32),
            ("trade_price", DataType::Int64),
            ("trade_qty", DataType::UInt64),
        ];
        for (i, (name, ty)) in columns.iter().enumerate() {
            let field = schema.fields().get(i).context("Missing tick column")?;
            ensure!(field.name() == name && field.data_type() == ty, "Expected {name} ({ty}) at column {i}");
        }
        let footer = schema.metadata();
        let base_json = footer.get("row_group_bases_us").context("Missing row_group_bases_us")?;
        let bases: Vec<i64> = serde_json::from_str(base_json)?;
        let scale = |name: &str, default: u64| -> Result<f64> {
            let n = footer.get(name).map(|s| s.parse::<u64>()).transpose()?.unwrap_or(default);
            ensure!(n > 0, "Invalid {name}");
            Ok(n as f64)
        };
        // timestamp_row_groups.py retains the BTC feed's integer units but omits the scales.
        let price_scale = scale("price_scale", 100)?;
        let qty_scale = scale("qty_scale", 100_000_000)?;
        ensure!(bases.len() == metadata.metadata().num_row_groups(), "Incorrect row group base count");
        let mut groups = Vec::new();
        for (index, base) in bases.into_iter().enumerate() {
            if range.is_empty() { break }
            let group = metadata.metadata().row_group(index);
            if let Some(Statistics::Int32(stats)) = group.column(0).statistics() {
                // Parquet stores UINT32 statistics as the bits of an INT32.
                let time_us = |offset: &i32| i128::from(base) + i128::from(*offset as u32);
                if stats.min_opt().is_some_and(|v| time_us(v) >= i128::from(range.end))
                    || stats.max_opt().is_some_and(|v| time_us(v) < i128::from(range.start)) { continue; }
            }
            groups.push((index, base));
        }
        Ok(Self {
            file, metadata, groups: groups.into_iter(), active: None,
            base: 0, rows, price_scale, qty_scale,
        })
    }

    fn next_batch(&mut self, range: &Range<i64>, previous: &mut Option<i64>) -> Result<Vec<Trade>> {
        loop {
            if self.active.is_none() {
                let Some((index, base)) = self.groups.next() else { return Ok(Vec::new()) };
                self.base = base;
                let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                    self.file.try_clone()?, self.metadata.clone(),
                );
                let projection = ProjectionMask::roots(builder.parquet_schema(), [0, 1, 2]);
                self.active = Some(builder.with_row_groups(vec![index])
                    .with_projection(projection)
                    .with_batch_size(self.rows)
                    .build()?);
            }
            let Some(batch) = self.active.as_mut().unwrap().next() else { self.active = None; continue };
            let batch = batch?;
            ensure!(batch.columns().iter().all(|c| c.null_count() == 0), "Null tick field");
            let offsets = batch.column(0).as_any().downcast_ref::<UInt32Array>().context("Invalid offsets")?;
            let prices = batch.column(1).as_any().downcast_ref::<Int64Array>().context("Invalid prices")?;
            let quantities = batch.column(2).as_any().downcast_ref::<UInt64Array>().context("Invalid quantities")?;
            let mut trades = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                let us = self.base.checked_add(i64::from(offsets.value(row))).context("Timestamp overflow")?;
                ensure!(previous.is_none_or(|last| last <= us), "Unsorted tick stream at {us} us");
                *previous = Some(us);
                if range.contains(&us) {
                    trades.push(Trade {
                        timestamp_ns: us.checked_mul(1000).context("Nanosecond overflow")?,
                        price: prices.value(row) as f64 / self.price_scale,
                        quantity: quantities.value(row) as f64 / self.qty_scale,
                    });
                }
            }
            if !trades.is_empty() { return Ok(trades) }
        }
    }
}
