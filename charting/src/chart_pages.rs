//! Builds the Arrow pages that charts request from a stored run.

use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Float64Array, Int8Array, Int64Array, RecordBatch};
use arrow_ipc::writer::FileWriter;
use arrow_schema::{DataType, Field, Schema};
use std::collections::HashMap;
use std::sync::Arc;
use market_data::candles::INTERVAL_NS;
use crate::recorder::StoredRun;
use crate::results::ResultStore;

const ROWS_PER_DAY: usize = 1440;

/// `rows` selects a page. Adding `days` also returns an overview of that range.
/// `days` without `rows` returns the whole range.
pub struct PageRequest { pub run_id: String, pub symbol: String, pub days: usize, pub offset: usize, pub rows: usize }

pub fn build(results: &Arc<ResultStore<StoredRun>>, request: &PageRequest) -> Result<Vec<u8>> {
    let run = results.get(&request.run_id).context("Backtest result expired or unknown; run the strategy again")?;
    let slot = run.data.symbols.iter().position(|symbol| symbol == &request.symbol)
        .context("Instrument is outside this backtest universe")?;
    let source = &run.data.candles[slot];
    let series = &run.series[slot];
    let (start, end) = if request.rows > 0 {
        ensure!(request.offset < source.rows, "Chart offset outside result");
        (request.offset, request.offset.saturating_add(request.rows).min(source.rows))
    } else {
        ensure!((1..=91).contains(&request.days), "Invalid chart range");
        (source.rows.saturating_sub(request.days * ROWS_PER_DAY), source.rows)
    };
    let bars = source.page(start, end)?;
    let mut metadata = serde_json::json!({
        "symbol": request.symbol, "position": run.positions[slot], "fills": run.account.fills_during(slot, start..end),
        "run_id": request.run_id, "offset": start, "total_rows": source.rows
    });
    // Viewport requests may ask for the range overview alongside the first
    // page. Later pages set days=0 and carry only their own candle/fill data.
    if request.rows > 0 && request.days > 0 {
        ensure!(request.days <= 91, "Invalid chart range");
        let range_start = source.rows.saturating_sub(request.days * ROWS_PER_DAY);
        let range_fills = run.account.fills_during(slot, range_start..source.rows);
        metadata["overview"] = serde_json::json!({
            "range_start": range_start, "rows": source.rows - range_start, "first_time": source.time_ms(range_start),
            "last_time": source.time_ms(source.rows - 1), "equity": run.account.curve(range_start..source.rows), "fill_count": range_fills.len(),
            "recent_fills": &range_fills[range_fills.len().saturating_sub(12)..]
        });
    }
    let chart_metadata = serde_json::to_string(&metadata)?;
    let fields = vec![
        Field::new("time", DataType::Int64, false),
        Field::new("open", DataType::Float64, false), Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false), Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("ema_fast", DataType::Float64, true), Field::new("ema_slow", DataType::Float64, true),
        Field::new("signal", DataType::Int8, false), Field::new("equity", DataType::Float64, false),
    ];
    let schema = Arc::new(Schema::new_with_metadata(fields, HashMap::from([("chart".into(), chart_metadata)])));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(bars.iter().map(|bar| (bar.timestamp_ns - INTERVAL_NS) / 1_000_000))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.open))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.high))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.low))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.close))),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|bar| bar.volume))),
        Arc::new(Float64Array::from_iter(series.fast[start..end].iter().map(|&value| value.is_finite().then_some(value)))),
        Arc::new(Float64Array::from_iter(series.slow[start..end].iter().map(|&value| value.is_finite().then_some(value)))),
        Arc::new(Int8Array::from(series.signals[start..end].to_vec())),
        Arc::new(Float64Array::from(run.account.equity[start..end].to_vec())),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    // Fixed-width columns need fewer than 80 bytes per row. The rest covers
    // headers, alignment and the metadata, which the footer repeats.
    let capacity = bars.len() * 80 + schema.metadata()["chart"].len() * 2 + 65_536;
    let mut writer = FileWriter::try_new(Vec::with_capacity(capacity), &schema)?;
    writer.write(&batch)?;
    Ok(writer.into_inner()?)
}
