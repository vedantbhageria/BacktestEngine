//! Keeps the account history of finished runs on disk.
//!
//!   data.runs_folder / BTCUSDT_ema_crossover_5f0c1a... /
//!       fills.parquet     every fill
//!       account.parquet   equity and cash per candle, plus the run's settings and totals
//!
//! A folder's name contains a code for everything in the run, so the same
//! backtest always has the same name and is never saved twice.
//!
//! `account.parquet` is written last, and a Parquet file cannot be opened
//! before its end is written. A run that was interrupted while saving is
//! therefore never listed. Running it again completes it.

use anyhow::{Context, Result, ensure};
use arrow_array::cast::AsArray;
use arrow_array::types::{ArrowPrimitiveType, Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMillisecondArray, UInt64Array};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde_json::{Map, Value, json};
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::account_history::{AccountHistory, RecordedFill, side};
use crate::candles::INTERVAL_MS;
use crate::data_manager::MarketData;

const FILLS: &str = "fills.parquet";
const ACCOUNT: &str = "account.parquet";
// Notes in the footer of account.parquet.
const RUN: &str = "run";
const CANDLE_FILES: &str = "candle_files";

/// `folder` is None when saving is turned off.
pub struct SavedRuns { folder: Option<PathBuf>, saving: Mutex<()> }

/// A run read back from disk.
pub struct SavedRun {
    /// The settings, totals and final positions that the run reported.
    pub details: Map<String, Value>,
    pub symbols: Vec<String>,
    pub first_ms: i64,
    pub account: AccountHistory,
    /// When each instrument's candle file was last changed.
    pub candle_files: Vec<SystemTime>,
}

/// Where a run is on disk, and whether an equal run had already put it there.
pub struct Saved { pub folder: PathBuf, pub before: bool }

impl SavedRuns {
    pub fn new(folder: &Path) -> Self {
        // Collected again so that every separator is the one of this system.
        Self { folder: (!folder.as_os_str().is_empty()).then(|| folder.components().collect()), saving: Mutex::new(()) }
    }

    /// `details` is the JSON that `load` gives back.
    pub fn save(&self, id: &str, details: &str, data: &MarketData, account: &AccountHistory) -> Result<Option<Saved>> {
        let Some(folder) = &self.folder else { return Ok(None) };
        let folder = folder.join(id);
        let (fills_file, account_file) = (folder.join(FILLS), folder.join(ACCOUNT));
        // Two equal runs can finish at the same time.
        let _alone = self.saving.lock().unwrap_or_else(|e| e.into_inner());
        if open(&fills_file).is_ok() && open(&account_file).is_ok() {
            // The list shows when a run was last made.
            File::options().write(true).open(&account_file)?.set_modified(SystemTime::now())?;
            return Ok(Some(Saved { folder, before: true }));
        }

        std::fs::create_dir_all(&folder).with_context(|| format!("Cannot create {}", folder.display()))?;
        let times = |values: &mut dyn Iterator<Item = i64>| -> ArrayRef { Arc::new(TimestampMillisecondArray::from_iter_values(values).with_timezone("UTC")) };
        let numbers = |values: &mut dyn Iterator<Item = f64>| -> ArrayRef { Arc::new(Float64Array::from_iter_values(values)) };
        let opening = |candle: usize| data.first_ms() + candle as i64 * INTERVAL_MS;
        let fills = data.symbols.iter().zip(&account.fills).map(|(symbol, fills)| RecordBatch::try_from_iter([
            ("symbol", Arc::new(StringArray::from_iter_values(fills.iter().map(|_| symbol))) as ArrayRef),
            ("candle_time", times(&mut fills.iter().map(|fill| opening(fill.candle as usize)))),
            ("time", times(&mut fills.iter().map(|fill| fill.time))),
            ("side", Arc::new(StringArray::from_iter_values(fills.iter().map(|fill| side(fill.buy))))),
            ("price", numbers(&mut fills.iter().map(|fill| fill.price))),
            ("quantity", numbers(&mut fills.iter().map(|fill| fill.quantity))),
            ("order_id", Arc::new(UInt64Array::from_iter_values(fills.iter().map(|fill| fill.order_id)))),
        ]));
        write(&fills_file, vec![], fills)?;
        let candles = RecordBatch::try_from_iter([
            ("candle_time", times(&mut (0..account.equity.len()).map(opening))),
            ("equity", numbers(&mut account.equity.iter().copied())), ("cash", numbers(&mut account.cash.iter().copied())),
        ]);
        let notes = vec![KeyValue::new(RUN.into(), details.to_owned()), KeyValue::new(CANDLE_FILES.into(), candle_files(data)?)];
        write(&account_file, notes, std::iter::once(candles))?;
        Ok(Some(Saved { folder, before: false }))
    }

    /// Every saved run, latest first, for the list in the window.
    pub fn list(&self) -> Result<Value> {
        let (mut runs, mut bytes, mut unreadable) = (Vec::new(), 0, 0);
        if let Some(folder) = &self.folder {
            let entries = match std::fs::read_dir(folder) {
                Err(error) if error.kind() == ErrorKind::NotFound => vec![], // nothing saved yet
                entries => entries.and_then(Iterator::collect::<Result<Vec<_>, _>>).with_context(|| format!("Cannot read data.runs_folder {}", folder.display()))?,
            };
            for entry in entries.iter().filter(|entry| entry.path().is_dir()) {
                match describe(&entry.path(), &entry.file_name().to_string_lossy()) {
                    Ok((size, run)) => { bytes += size; runs.push(run); }
                    Err(_) => unreadable += 1,
                }
            }
            runs.sort_by_key(|run| std::cmp::Reverse(run["saved_ms"].as_u64()));
        }
        Ok(json!({ "folder": self.folder, "bytes": bytes, "unreadable": unreadable, "runs": runs }))
    }

    pub fn load(&self, id: &str) -> Result<SavedRun> {
        // An id becomes part of a path, so it must stay a plain name.
        let plain = !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte));
        let folder = self.folder.as_ref().filter(|_| plain).map(|folder| folder.join(id)).filter(|folder| folder.is_dir())
            .context("This run is no longer in memory and is not saved. Run the strategy again")?;

        let file = open(&folder.join(ACCOUNT))?;
        let details: Map<String, Value> = serde_json::from_str(note(&file, RUN)?)?;
        let symbols: Vec<String> = details.get("symbols").context("Missing instruments").and_then(|value| Ok(serde_json::from_value(value.clone())?))?;
        let first_ms = details.get("first_open_ms").and_then(Value::as_i64).context("Missing start time")?;
        let quantity_lot = details.get("sandbox").and_then(|sandbox| sandbox["instrument"]["quantity_lot"].as_f64()).context("Missing quantity_lot")?;
        let candle_files = serde_json::from_str::<Vec<u64>>(note(&file, CANDLE_FILES)?)?.into_iter()
            .map(|ns| UNIX_EPOCH + std::time::Duration::from_nanos(ns)).collect::<Vec<_>>();
        let rows = usize::try_from(file.metadata().file_metadata().num_rows())?;
        ensure!(rows > 0 && candle_files.len() == symbols.len(), "Incomplete run in {}", folder.display());

        let mut account = AccountHistory::new(rows, symbols.len(), quantity_lot);
        for batch in file.build()? {
            let batch = batch?;
            account.equity.extend_from_slice(numbers::<Float64Type>(&batch, "equity")?);
            account.cash.extend_from_slice(numbers::<Float64Type>(&batch, "cash")?);
        }
        // The fills of one instrument follow each other.
        let mut slot = 0;
        for batch in open(&folder.join(FILLS))?.build()? {
            let batch = batch?;
            let (names, sides) = (texts(&batch, "symbol")?, texts(&batch, "side")?);
            let (candle_times, times) = (numbers::<TimestampMillisecondType>(&batch, "candle_time")?, numbers::<TimestampMillisecondType>(&batch, "time")?);
            let (prices, quantities) = (numbers::<Float64Type>(&batch, "price")?, numbers::<Float64Type>(&batch, "quantity")?);
            let order_ids = numbers::<UInt64Type>(&batch, "order_id")?;
            for row in 0..batch.num_rows() {
                if symbols[slot] != names.value(row) {
                    slot = symbols.iter().position(|symbol| symbol == names.value(row)).context("A fill has an unknown instrument")?;
                }
                account.fills[slot].push(RecordedFill {
                    time: times[row], buy: sides.value(row) == side(true), price: prices[row], quantity: quantities[row],
                    order_id: order_ids[row], candle: u32::try_from((candle_times[row] - first_ms) / INTERVAL_MS)?,
                });
            }
        }
        Ok(SavedRun { details, symbols, first_ms, account, candle_files })
    }
}

/// Names a run after its instruments, its strategy and a code for everything in it.
pub fn name(strategy: &str, details: &str, data: &MarketData) -> Result<String> {
    // FNV-1a. The code must not change when this program is built again.
    let code = details.bytes().chain(candle_files(data)?.bytes())
        .fold(0xcbf2_9ce4_8422_2325, |code: u64, byte| (code ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3));
    let instruments = match &data.symbols[..] {
        [symbol] => symbol.chars().map(|letter| if letter.is_ascii_alphanumeric() { letter } else { '-' }).collect(),
        symbols => format!("{}-instruments", symbols.len()),
    };
    Ok(format!("{instruments}_{strategy}_{code:016x}"))
}

/// When each candle file was last changed, as JSON.
fn candle_files(data: &MarketData) -> Result<String> {
    let times = data.candles.iter().map(|source| Ok(u64::try_from(source.modified.duration_since(UNIX_EPOCH)?.as_nanos())?)).collect::<Result<Vec<_>>>()?;
    Ok(serde_json::to_string(&times)?)
}

/// A run's size on disk and its line in the list.
fn describe(folder: &Path, id: &str) -> Result<(u64, Value)> {
    let (account, fills) = (std::fs::metadata(folder.join(ACCOUNT))?, std::fs::metadata(folder.join(FILLS))?);
    let saved_ms = u64::try_from(account.modified()?.duration_since(UNIX_EPOCH)?.as_millis())?;
    let run: Value = serde_json::from_str(note(&open(&folder.join(ACCOUNT))?, RUN)?)?;
    let mut line = json!({ "run_id": id, "saved_ms": saved_ms, "symbol": run["symbols"][0], "fill_at": run["sandbox"]["execution"]["fill_at"],
        "initial_equity": run["summary"]["initial_equity"], "final_equity": run["summary"]["final_equity"] });
    for name in ["instrument_count", "strategy", "fast", "slow", "quantity", "first_open_ms", "last_open_ms"] { line[name] = run[name].clone(); }
    Ok((account.len() + fills.len(), line))
}

fn write(path: &Path, notes: Vec<KeyValue>, batches: impl Iterator<Item = Result<RecordBatch, arrow_schema::ArrowError>>) -> Result<()> {
    let mut settings = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?)).set_key_value_metadata(Some(notes));
    // These save faster and smaller than with Parquet's default, a dictionary.
    for (column, encoding) in [("candle_time", Encoding::DELTA_BINARY_PACKED), ("time", Encoding::DELTA_BINARY_PACKED), ("order_id", Encoding::DELTA_BINARY_PACKED),
                               ("equity", Encoding::BYTE_STREAM_SPLIT), ("cash", Encoding::BYTE_STREAM_SPLIT), ("price", Encoding::BYTE_STREAM_SPLIT)] {
        settings = settings.set_column_encoding(column.into(), encoding).set_column_dictionary_enabled(column.into(), false);
    }
    let mut batches = batches.peekable();
    let schema = match batches.peek() { Some(Ok(batch)) => batch.schema(), _ => batches.next().context("Nothing to save")??.schema() };
    (|| {
        let mut writer = ArrowWriter::try_new(File::create(path)?, schema, Some(settings.build()))?;
        for batch in batches { writer.write(&batch?)?; }
        writer.close()?;
        Ok::<_, anyhow::Error>(())
    })().with_context(|| format!("Cannot write {}", path.display()))
}

type Reader = ParquetRecordBatchReaderBuilder<File>;

fn open(path: &Path) -> Result<Reader> {
    let open = || Ok::<_, anyhow::Error>(Reader::try_new(File::open(path)?)?.with_batch_size(65_536));
    open().with_context(|| format!("Cannot read {}", path.display()))
}

fn note<'a>(file: &'a Reader, name: &str) -> Result<&'a str> {
    file.schema().metadata().get(name).map(String::as_str).with_context(|| format!("Missing note {name}"))
}

fn numbers<'a, T: ArrowPrimitiveType>(batch: &'a RecordBatch, name: &str) -> Result<&'a [T::Native]> {
    let column = batch.column_by_name(name).and_then(|column| column.as_primitive_opt::<T>()).filter(|column| column.null_count() == 0);
    Ok(column.with_context(|| format!("Missing column {name}"))?.values())
}

fn texts<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let column = batch.column_by_name(name).and_then(|column| column.as_string_opt::<i32>()).filter(|column| column.null_count() == 0);
    column.with_context(|| format!("Missing column {name}"))
}
