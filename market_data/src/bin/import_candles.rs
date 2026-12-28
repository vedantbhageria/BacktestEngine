//! import_candles OLD_FOLDER MARKET_FOLDER
//! Copies candles from the former layout, one file per instrument, into one
//! file per month. Reads every copy back and compares it. Changes no old file.

use anyhow::{Context, Result, ensure};
use arrow_array::{Int64Array, UInt32Array, UInt64Array};
use market_data::candles::{Candle, Source, write};
use market_data::SCALE;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::File;
use std::path::{Path, PathBuf};

fn read(path: &Path) -> Result<(String, Vec<Candle>)> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    let notes = builder.schema().metadata().clone();
    let note = |name: &str| notes.get(name).with_context(|| format!("Missing {name}"));
    ensure!(note("bar_interval_ms")? == "60000" && note("price_scale")? == &SCALE.to_string(), "Unexpected interval or price scale");
    let bases: Vec<i64> = serde_json::from_str(note("row_group_bases_ms")?)?;
    ensure!(bases.len() == builder.metadata().num_row_groups(), "Invalid row-group metadata");
    let mut candles = Vec::new();
    for (index, base) in bases.into_iter().enumerate() {
        for batch in ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.with_row_groups(vec![index]).build()? {
            let batch = batch?;
            let offsets = batch.column(0).as_any().downcast_ref::<UInt32Array>().context("Invalid times")?;
            let price = |index: usize| batch.column(index).as_any().downcast_ref::<Int64Array>().context("Invalid prices");
            let (open, high, low, close) = (price(1)?, price(2)?, price(3)?, price(4)?);
            let volume = batch.column(5).as_any().downcast_ref::<UInt64Array>().context("Invalid volume")?;
            candles.extend((0..batch.num_rows()).map(|row| Candle { open_ms: base + i64::from(offsets.value(row)),
                prices: [open.value(row), high.value(row), low.value(row), close.value(row)], volume: volume.value(row) }));
        }
    }
    Ok((notes.get("source").cloned().unwrap_or_default(), candles))
}

fn copy(old: &Path, market: &Path) -> Result<usize> {
    let symbol = old.file_stem().context("Missing instrument")?.to_string_lossy();
    let (source, candles) = read(old)?;
    let files = write(market, &symbol, &source, &candles)?;
    let mut copied = Vec::new();
    for file in &files { copied.extend(read(file)?.1); }
    ensure!(copied == candles, "The copy differs");
    ensure!(Source::open(&files, (i64::MIN, i64::MAX))?.rows == candles.len(), "The copy is incomplete");
    Ok(candles.len())
}

fn main() -> Result<()> {
    let folders = std::env::args_os().skip(1).map(PathBuf::from).collect::<Vec<_>>();
    let [old, market] = folders.as_slice() else { anyhow::bail!("Usage: import_candles OLD_FOLDER MARKET_FOLDER") };
    let mut files = std::fs::read_dir(old)?.map(|entry| Ok(entry?.path())).collect::<Result<Vec<_>>>()?;
    files.retain(|path| path.extension().is_some_and(|extension| extension == "parquet"));
    files.sort();
    ensure!(!files.is_empty(), "No Parquet files in {}", old.display());
    let mut candles = 0;
    for file in &files { candles += copy(file, market).with_context(|| format!("Copying {}", file.display()))?; }
    println!("{candles} candles of {} instruments copied and compared", files.len());
    Ok(())
}
