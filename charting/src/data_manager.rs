//! Finds instruments and opens the candles a run needs.

use anyhow::{Context, Result, ensure};
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::UNIX_EPOCH;
use serde_json::Value;
use market_data::Kind;
use market_data::candles::{self, INTERVAL_MS, Source};
use crate::control_panel::{DataSettings, RunPlan};

pub const ALL: &str = "ALL";

pub struct DataManager { market: String, files: BTreeMap<String, Vec<PathBuf>> }

/// Instruments that share one minute grid. Slots follow the order of `symbols`.
pub struct MarketData { pub market: String, pub symbols: Vec<String>, pub candles: Vec<Source> }

impl DataManager {
    pub fn open(settings: &DataSettings) -> Result<Self> {
        let folder = settings.folder.display();
        let files = Kind::Candles.instruments(&settings.folder).with_context(|| format!("Cannot use data.folder {folder}"))?;
        let default = &settings.default_symbol;
        ensure!(default == ALL || files.contains_key(default), "data.default_symbol {default} is not in {folder}");
        Ok(Self { market: settings.market.clone(), files })
    }

    pub fn symbols(&self) -> Vec<&String> { self.files.keys().collect() }

    pub fn load(&self, plan: &RunPlan) -> Result<MarketData> {
        let window = candles::bounds(&plan.start_date, &plan.end_date)?;
        let symbols: Vec<String> = if plan.symbol == ALL { self.files.keys().cloned().collect() } else { vec![plan.symbol.clone()] };
        let candles = symbols.iter().map(|symbol| {
            let files = self.files.get(symbol).context("Unknown instrument")?;
            Source::open(files, window).with_context(|| symbol.clone())
        }).collect::<Result<Vec<_>>>()?;
        MarketData::new(self.market.clone(), symbols, candles)
    }

    /// An instrument's closing price in a candle of a saved run. `before`
    /// is what `file_times` gave for that run.
    pub fn close_at(&self, symbol: &str, opened_ms: i64, before: &Value) -> Result<f64> {
        let files = self.files.get(symbol).context("No candle files in data.folder")?;
        let source = Source::open(files, (opened_ms, opened_ms + INTERVAL_MS))?;
        ensure!(file_times(&source)?.as_object().is_some_and(|now| now.iter().all(|(file, time)| &before[file] == time)), "The candle file changed after this run");
        source.close(0)
    }
}

/// When each candle file in use was last changed, by the name of the file.
pub fn file_times(source: &Source) -> Result<Value> {
    source.files().map(|(name, modified)| Ok((name, u64::try_from(modified.duration_since(UNIX_EPOCH)?.as_nanos())?))).collect()
}

impl MarketData {
    pub fn new(market: String, symbols: Vec<String>, candles: Vec<Source>) -> Result<Self> {
        let first = candles.first().context("No instruments selected")?;
        ensure!(candles.iter().all(|source| source.rows == first.rows && source.first_ms == first.first_ms),
            "Minute instruments must share the same time grid");
        Ok(Self { market, symbols, candles })
    }

    pub fn rows(&self) -> usize { self.candles[0].rows }
    pub fn first_ms(&self) -> i64 { self.candles[0].first_ms }
    pub fn total_bars(&self) -> usize { self.rows() * self.candles.len() }
    pub fn instruments(&self) -> Vec<InstrumentId> { (0..self.candles.len()).map(|slot| InstrumentId::new(0, slot as u32)).collect() }

    pub fn registry(&self) -> Result<MarketRegistry> {
        Ok(MarketRegistry::new(vec![MarketDefinition::new(self.market.clone(), self.symbols.clone())?])?)
    }

    pub fn allocated_bytes(&self) -> usize {
        self.market.capacity() + self.candles.capacity() * size_of::<Source>()
            + self.candles.iter().map(Source::allocated_bytes).sum::<usize>()
            + self.symbols.capacity() * size_of::<String>() + self.symbols.iter().map(String::capacity).sum::<usize>()
    }
}
