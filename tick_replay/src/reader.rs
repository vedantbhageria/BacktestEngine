use std::{fs::File, path::Path, ops::Range, vec::IntoIter};
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, UInt32Array, Int64Array, UInt64Array};
use arrow_schema::DataType;
use backtest_engine::market::Trade;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
};
use parquet::file::statistics::Statistics;

pub(crate) struct Reader {
    file: File,
    metadata: ArrowReaderMetadata,
    groups: IntoIter<(usize, i64)>,
    active: Option<ParquetRecordBatchReader>,
    base: i64,
    previous: Option<i64>,
    range: Range<i64>,
    rows: usize,
    price_scale: f64,
    qty_scale: f64,
}

impl Reader {
    pub fn open(path: &Path, range: Range<i64>, rows: usize) -> Result<Self> {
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
            base: 0, previous: None, range, rows, price_scale, qty_scale,
        })
    }

    pub fn next_batch(&mut self) -> Result<Vec<Trade>> {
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
                ensure!(self.previous.is_none_or(|last| last <= us), "Unsorted tick stream at {us} us");
                self.previous = Some(us);
                if self.range.contains(&us) {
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
