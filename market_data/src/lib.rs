//! Where market data is stored, and how it is written and read. Everything is
//! Parquet:
//!
//!   MARKET/candles_1m/BTCUSDT/2026-09.parquet     one file per UTC month
//!   MARKET/ticks/BTCUSDT/2026-12-25.parquet       one file per UTC day
//!
//! A new month or day is a new file, so the older ones never change.

pub mod candles;
mod table;
pub mod ticks;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Days, Months, NaiveDate};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Prices and quantities are stored as whole numbers of 1/SCALE.
pub const SCALE: i64 = 100_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind { Candles, Ticks }

impl Kind {
    pub fn folder(self) -> &'static str { match self { Self::Candles => "candles_1m", Self::Ticks => "ticks" } }

    /// The file of an instrument that holds a time.
    pub fn file(self, market: &Path, symbol: &str, time_ms: i64) -> Result<PathBuf> {
        let time = DateTime::from_timestamp_millis(time_ms).context("Invalid time")?;
        let format = match self { Self::Candles => "%Y-%m", Self::Ticks => "%Y-%m-%d" };
        Ok(market.join(self.folder()).join(symbol).join(format!("{}.parquet", time.format(format))))
    }

    /// The times a file can hold according to its name, as [start, end) in milliseconds.
    pub fn period(self, file: &Path) -> Result<(i64, i64)> {
        let name = file.file_stem().and_then(|name| name.to_str()).unwrap_or_default();
        let (length, day, expected) = match self {
            Self::Candles => (7, format!("{name}-01"), "a month such as 2026-09.parquet"),
            Self::Ticks => (10, name.to_owned(), "a day such as 2026-12-25.parquet"),
        };
        let start = NaiveDate::parse_from_str(&day, "%Y-%m-%d").ok().filter(|_| name.len() == length);
        let start = start.with_context(|| format!("{} is not named after {expected}", file.display()))?;
        let end = match self { Self::Candles => start.checked_add_months(Months::new(1)), Self::Ticks => start.checked_add_days(Days::new(1)) };
        let midnight = |date: NaiveDate| date.and_hms_opt(0, 0, 0).expect("Midnight exists").and_utc().timestamp_millis();
        Ok((midnight(start), midnight(end.context("Invalid date")?)))
    }

    /// Every instrument of a market with its files, both in order.
    pub fn instruments(self, market: &Path) -> Result<BTreeMap<String, Vec<PathBuf>>> {
        let folder = market.join(self.folder());
        let list = |folder: &Path| std::fs::read_dir(folder).and_then(Iterator::collect::<std::io::Result<Vec<_>>>)
            .with_context(|| format!("Cannot read {}", folder.display()));
        let mut instruments = BTreeMap::new();
        for entry in list(&folder)?.into_iter().filter(|entry| entry.path().is_dir()) {
            let mut files = list(&entry.path())?.into_iter().map(|file| file.path())
                .filter(|path| path.extension().is_some_and(|extension| extension == "parquet")).collect::<Vec<_>>();
            files.sort();
            for file in &files { self.period(file)?; }
            if !files.is_empty() { instruments.insert(entry.file_name().to_string_lossy().into_owned(), files); }
        }
        ensure!(!instruments.is_empty(), "No instruments in {}", folder.display());
        Ok(instruments)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_periods_belong_together() {
        let market = Path::new("m");
        // Leap day, new year and names with a dot.
        for (kind, time, expected, days) in [
            (Kind::Candles, "2028-02-29T23:59:59Z", "m/candles_1m/BRK.B/2028-02.parquet", 29),
            (Kind::Candles, "2026-12-31T00:00:00Z", "m/candles_1m/BRK.B/2026-12.parquet", 31),
            (Kind::Ticks, "2026-12-31T23:59:59Z", "m/ticks/BRK.B/2026-12-31.parquet", 1),
        ] {
            let time = DateTime::parse_from_rfc3339(time).unwrap().timestamp_millis();
            let file = kind.file(market, "BRK.B", time).unwrap();
            assert_eq!(file, Path::new(expected));
            let (start, end) = kind.period(&file).unwrap();
            assert!((start..end).contains(&time) && end - start == days * 86_400_000);
        }
        for name in ["2026-13", "2026-9", "2026-09-01", "BTCUSDT", ""] { assert!(Kind::Candles.period(Path::new(&format!("{name}.parquet"))).is_err(), "{name}"); }
        for name in ["2026-12", "2026-02-30", "2026-1-1"] { assert!(Kind::Ticks.period(Path::new(&format!("{name}.parquet"))).is_err(), "{name}"); }
    }
}
