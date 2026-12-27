//! convert_logs OUTPUT_FOLDER LOG...
//! Joins logs into one new folder of Parquet files.

use anyhow::{Result, ensure};
use std::path::PathBuf;

fn main() -> Result<()> {
    let paths = std::env::args_os().skip(1).map(PathBuf::from).collect::<Vec<_>>();
    ensure!(paths.len() >= 2, "Usage: convert_logs OUTPUT_FOLDER LOG...");
    let report = live_data::convert(&paths[1..], &paths[0])?;
    println!("{} candles and {} ticks in {} files", report.candles, report.ticks, report.files.len());
    if report.unused_candles > 0 { println!("{} candles not used, so that all files cover the same minutes", report.unused_candles); }
    for (symbol, reason) in &report.left_out { println!("No candle file for {symbol}: {reason}"); }
    if !report.silent.is_empty() { println!("No data at all for {}", report.silent.join(", ")); }
    if report.lost_events > 0 { println!("{} events were lost while recording", report.lost_events); }
    if report.ignored_bytes > 0 { println!("{} incomplete bytes ignored at the end of a log", report.ignored_bytes); }
    for gap in &report.gaps { println!("{} had no connection from {} to {} ns", gap.symbol, gap.start_ns, gap.end_ns); }
    for missing in &report.missing_minutes { println!("{} is missing {} minutes from {} ms", missing.symbol, missing.minutes, missing.first_ms); }
    Ok(())
}
