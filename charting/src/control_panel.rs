//! The control panel: every setting in the program, in one place.
//!
//! `backtest.toml` and `--set` overrides become checked `Settings` at startup.
//! Each run request is then combined with them into one `RunPlan`. Nothing else
//! reads files, arguments or environment variables to decide how to behave.

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use crate::strategy_manager;

pub const USAGE: &str = "Usage: backtest_chart_server [backtest.toml] [--set section.name=value]... [--exit-with-parent]";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub app: AppSettings,
    pub data: DataSettings,
    pub strategy: StrategySettings,
    pub sandbox: SandboxDials,
    pub engine: EngineSettings,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AppSettings { pub listen: String, pub web_folder: PathBuf }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DataSettings {
    pub folder: PathBuf,
    /// Empty saves nothing.
    pub runs_folder: PathBuf,
    pub market: String,
    pub default_symbol: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyName { EmaCrossover }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StrategySettings { pub name: StrategyName, pub fast: usize, pub slow: usize, pub quantity: f64 }

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SandboxDials { pub execution: ExecutionDials, pub account: AccountDials, pub risk: RiskDials, pub instrument: InstrumentDials }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillAt { NextOpen, NextClose, SameClose }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Remainder { Cancel, Keep }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitFill { TradeThrough, Touch, QueueAhead }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExecutionDials {
    pub fill_at: FillAt,
    pub latency_ms: f64,
    pub spread_percent: f64,
    pub slippage_percent: f64,
    pub volume_participation_percent: f64,
    pub unfilled_market_orders: Remainder,
    pub limit_fill: LimitFill,
    pub queue_ahead_lots: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Margin { Cash, Fixed }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AccountDials {
    pub currency: String,
    pub starting_cash: f64,
    pub fee_percent: f64,
    pub market_order_buffer_percent: f64,
    pub cash_shortfall: Remainder,
    pub margin: Margin,
    pub initial_margin_percent: f64,
    pub maintenance_margin_percent: f64,
}

/// 0 turns a limit off.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RiskDials { pub max_order_value: f64, pub max_position_value: f64, pub max_daily_loss_percent: f64 }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InstrumentDials { pub price_tick: f64, pub quantity_lot: f64 }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStorage {
    Full,
    /// The former `compact` and `background` did the same work more slowly.
    #[serde(alias = "compact", alias = "background")]
    Slots,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueWait { Adaptive, Spin, Yield }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EngineSettings {
    pub max_parallel_runs: usize,
    pub chart_result_mb: usize,
    pub result_wait_seconds: u64,
    pub order_storage: OrderStorage,
    pub scratch_folder: PathBuf,
    pub timestamps_per_block: usize,
    pub queue_blocks: usize,
    pub queue_wait: QueueWait,
    pub queue_spin_attempts: u32,
    pub queue_yield_attempts: u32,
}

impl Default for AppSettings {
    fn default() -> Self { Self { listen: "127.0.0.1:18765".into(), web_folder: PathBuf::new() } }
}

impl Default for DataSettings {
    fn default() -> Self {
        Self { folder: "data/crypto".into(), runs_folder: "data/runs".into(),
            market: "Synthetic Binance".into(), default_symbol: "BTCUSDT".into() }
    }
}

impl Default for StrategySettings {
    fn default() -> Self { Self { name: StrategyName::EmaCrossover, fast: 20, slow: 50, quantity: 0.05 } }
}

impl Default for ExecutionDials {
    fn default() -> Self {
        Self { fill_at: FillAt::NextOpen, latency_ms: 0.0, spread_percent: 0.1, slippage_percent: 0.05,
            volume_participation_percent: 10.0, unfilled_market_orders: Remainder::Cancel,
            limit_fill: LimitFill::TradeThrough, queue_ahead_lots: 0 }
    }
}

impl Default for AccountDials {
    fn default() -> Self {
        Self { currency: "USDT".into(), starting_cash: 100_000.0, fee_percent: 0.1, market_order_buffer_percent: 6.0,
            cash_shortfall: Remainder::Cancel, margin: Margin::Cash,
            initial_margin_percent: 100.0, maintenance_margin_percent: 100.0 }
    }
}

impl Default for InstrumentDials {
    fn default() -> Self { Self { price_tick: 0.00000001, quantity_lot: 0.001 } }
}

impl Default for EngineSettings {
    fn default() -> Self {
        Self { max_parallel_runs: 0, chart_result_mb: 1024, result_wait_seconds: 30, order_storage: OrderStorage::Full,
            scratch_folder: PathBuf::new(), timestamps_per_block: 64, queue_blocks: 8, queue_wait: QueueWait::Adaptive,
            queue_spin_attempts: 128, queue_yield_attempts: 32 }
    }
}

/// What the dashboard may choose for a run. Missing values use the panel's.
#[derive(Debug, Default)]
pub struct RunRequest {
    pub symbol: Option<String>,
    pub fast: Option<usize>,
    pub slow: Option<usize>,
    pub quantity_lots: Option<u64>,
    pub start_date: String,
    pub end_date: String,
    pub summary_only: bool,
}

/// Everything one run uses. Logged before the run starts.
#[derive(Debug, Clone, Serialize)]
pub struct RunPlan {
    pub symbol: String,
    pub start_date: String,
    pub end_date: String,
    pub summary_only: bool,
    pub strategy: StrategySettings,
    pub quantity_lots: u64,
    pub sandbox: SandboxDials,
    pub engine: EngineSettings,
}

pub struct ControlPanel {
    pub settings: Settings,
    /// The desktop app closes its end of standard input when it stops.
    pub exit_with_parent: bool,
}

impl ControlPanel {
    pub fn from_args(args: impl Iterator<Item = String>) -> Result<Self> {
        let (mut file, mut overrides, mut exit_with_parent) = (None, Vec::new(), false);
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--set" => overrides.push(args.next().context("--set needs section.name=value")?),
                "--exit-with-parent" => exit_with_parent = true,
                _ if arg.starts_with("--") || file.is_some() => bail!("Unexpected argument {arg}\n{USAGE}"),
                _ => file = Some(PathBuf::from(arg)),
            }
        }
        for (old, new) in [("BTE_COMPACT_ORDERS", "order_storage"), ("BTE_CHART_RESULT_MB", "chart_result_mb")] {
            if std::env::var_os(old).is_some() { eprintln!("settings | {old} is no longer read; use engine.{new}"); }
        }
        let file = file.unwrap_or_else(|| "backtest.toml".into());
        let text = std::fs::read_to_string(&file).with_context(|| format!("Cannot read the control panel {}\n{USAGE}", file.display()))?;
        let folder = std::path::absolute(&file)?.parent().context("Control panel has no folder")?.to_owned();
        let settings = Settings::parse(&text, &overrides, &folder).with_context(|| format!("In control panel {}", file.display()))?;
        Ok(Self { settings, exit_with_parent })
    }

    /// Combine a request with the settings. The result is complete and checked.
    pub fn plan(&self, request: RunRequest) -> Result<RunPlan> {
        let settings = &self.settings;
        let lot = settings.sandbox.instrument.quantity_lot;
        let mut strategy = settings.strategy.clone();
        strategy.fast = request.fast.unwrap_or(strategy.fast);
        strategy.slow = request.slow.unwrap_or(strategy.slow);
        let quantity_lots = match request.quantity_lots {
            Some(lots) => lots,
            None => whole(strategy.quantity / lot).context("strategy.quantity must be a multiple of sandbox.instrument.quantity_lot")?,
        };
        strategy.quantity = quantity_lots as f64 * lot;
        ensure!((1..=1_000_000).contains(&quantity_lots), "Invalid order quantity");
        strategy_manager::check(&strategy)?;
        Ok(RunPlan {
            symbol: request.symbol.unwrap_or_else(|| settings.data.default_symbol.clone()),
            start_date: request.start_date, end_date: request.end_date, summary_only: request.summary_only,
            strategy, quantity_lots, sandbox: settings.sandbox.clone(), engine: settings.engine.clone(),
        })
    }
}

impl Settings {
    /// Relative folders are resolved from the control panel's own folder.
    fn parse(text: &str, overrides: &[String], folder: &Path) -> Result<Self> {
        // Parse the file alone first, so its errors carry line numbers.
        toml::from_str::<Settings>(text)?;
        let mut table: toml::Table = toml::from_str(text)?;
        for setting in overrides {
            let (name, value) = setting.split_once('=').with_context(|| format!("--set {setting} needs section.name=value"))?;
            // A bare word or path is text. Anything else is an ordinary TOML value.
            let parsed = toml::from_str::<toml::Table>(&format!("value = {value}")).ok()
                .and_then(|mut table| table.remove("value")).unwrap_or_else(|| value.into());
            let mut names = name.trim().split('.').collect::<Vec<_>>();
            let last = names.pop().unwrap_or_default();
            let mut section = &mut table;
            for name in names {
                section = section.entry(name).or_insert_with(|| toml::Table::new().into())
                    .as_table_mut().with_context(|| format!("--set {setting}: {name} is not a section"))?;
            }
            section.insert(last.into(), parsed);
        }
        let mut settings: Settings = table.try_into().context("After applying --set")?;
        settings.data.folder = folder.join(&settings.data.folder);
        // These two have a meaning when they are empty.
        for path in [&mut settings.data.runs_folder, &mut settings.app.web_folder] {
            if !path.as_os_str().is_empty() { *path = folder.join(&path); }
        }
        settings.engine.scratch_folder = if settings.engine.scratch_folder.as_os_str().is_empty() {
            std::env::temp_dir()
        } else { folder.join(&settings.engine.scratch_folder) };
        settings.check()?;
        Ok(settings)
    }

    fn check(&self) -> Result<()> {
        let listen: SocketAddr = self.app.listen.parse().context("app.listen must be an address and port, such as 127.0.0.1:18765")?;
        ensure!(listen.ip().is_loopback(), "app.listen must stay on this machine, such as 127.0.0.1:18765");
        let engine = &self.engine;
        ensure!(engine.chart_result_mb > 0 && engine.chart_result_mb.checked_mul(1 << 20).is_some(), "engine.chart_result_mb must be a positive whole number of MiB");
        ensure!((1..=65_536).contains(&engine.timestamps_per_block), "engine.timestamps_per_block must be from 1 to 65,536");
        ensure!((2..=65_536).contains(&engine.queue_blocks) && engine.queue_blocks.is_power_of_two(), "engine.queue_blocks must be a power of two, from 2 to 65,536");
        // Building once proves that every dial maps onto the engine.
        crate::sandbox_builder::build(&self.sandbox, engine, &[])?;
        let lots = whole(self.strategy.quantity / self.sandbox.instrument.quantity_lot);
        ensure!(lots.is_some_and(|lots| (1..=1_000_000).contains(&lots)),
            "strategy.quantity must be a multiple of sandbox.instrument.quantity_lot, from 1 to 1,000,000 lots");
        strategy_manager::check(&self.strategy)
    }
}

/// A whole number, allowing for decimal fractions that binary cannot store.
pub fn whole(value: f64) -> Option<u64> {
    let rounded = value.round();
    ((value - rounded).abs() <= 1e-9 * rounded.max(1.0) && (0.0..9e15).contains(&rounded)).then_some(rounded as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str, overrides: &[&str]) -> Result<Settings> {
        Settings::parse(text, &overrides.iter().map(|value| value.to_string()).collect::<Vec<_>>(), Path::new("base"))
    }

    #[test]
    fn shipped_control_panel_lists_every_setting_at_its_default() -> Result<()> {
        let text = include_str!("../../backtest.toml");
        assert_eq!(toml::from_str::<Settings>(text)?, Settings::default());
        fn names(prefix: &str, table: &toml::Table, out: &mut Vec<String>) {
            for (name, value) in table {
                let name = format!("{prefix}{name}");
                match value.as_table() { Some(table) => names(&(name + "."), table, out), None => out.push(name) }
            }
        }
        let (mut listed, mut known) = (Vec::new(), Vec::new());
        names("", &toml::from_str(text)?, &mut listed);
        names("", &toml::Table::try_from(Settings::default())?, &mut known);
        listed.sort();
        known.sort();
        assert_eq!(listed, known);
        Ok(())
    }

    #[test]
    fn overrides_are_typed_and_folders_are_relative_to_the_file() -> Result<()> {
        let settings = parse("[strategy]\nfast = 5\n", &["app.listen=127.0.0.1:0", "strategy.slow=9", r"data.folder=D:\some folder", "sandbox.execution.fill_at=next_close"])?;
        assert_eq!((settings.strategy.fast, settings.strategy.slow), (5, 9));
        assert_eq!(settings.app.listen, "127.0.0.1:0");
        assert_eq!(settings.sandbox.execution.fill_at, FillAt::NextClose);
        #[cfg(windows)]
        assert_eq!(settings.data.folder, Path::new(r"D:\some folder"));
        assert_eq!(parse("[data]\nfolder = 'x'", &[])?.data.folder, Path::new("base").join("x"));
        assert_eq!(parse("", &[])?.data.runs_folder, Path::new("base").join("data/runs"));
        assert_eq!(parse("", &["data.runs_folder="])?.data.runs_folder, Path::new(""));
        for former in ["compact", "background"] {
            assert_eq!(parse("", &[&format!("engine.order_storage={former}")])?.engine.order_storage, OrderStorage::Slots);
        }
        Ok(())
    }

    #[test]
    fn mistakes_are_refused_with_the_setting_name() {
        for (text, set, expected) in [
            ("[strategy]\nfsat = 5", "", "fsat"),
            ("[sandbox.execution]\nfill_at = 'today'", "", "next_open"),
            ("", "app.listen=0.0.0.0:80", "app.listen"),
            ("", "strategy.fast=50", "fast < slow"),
            ("", "strategy.quantity=0.0505", "strategy.quantity"),
            ("", "sandbox.account.fee_percent=0.005", "fee_percent"),
            ("", "sandbox.execution.spread_percent=-1", "spread"),
            ("[sandbox.execution]\nlatency_ms = 1.0", "sandbox.execution.fill_at=same_close", "latency_ms"),
            ("", "sandbox.risk.max_order_value=-1", "risk.max_order_value"),
            ("", "sandbox.risk.max_position_value=1e-15", "risk.max_position_value"),
            ("", "sandbox.risk.max_daily_loss_percent=0.005", "risk.max_daily_loss_percent"),
            ("", "sandbox.risk.max_daily_loss_percent=101", "risk.max_daily_loss_percent"),
            ("", "sandbox.instrument.price_tick=0", "price_tick"),
            ("", "engine.chart_result_mb=0", "chart_result_mb"),
            ("", "engine.queue_blocks=3", "power of two"),
            ("", "engine.nothing=1", "nothing"),
        ] {
            let error = format!("{:#}", parse(text, &if set.is_empty() { vec![] } else { vec![set] }).unwrap_err());
            assert!(error.contains(expected), "{text}{set}: {error}");
        }
    }

    #[test]
    fn requests_override_only_what_they_name() -> Result<()> {
        let panel = ControlPanel { settings: Settings::default(), exit_with_parent: false };
        let plan = panel.plan(RunRequest { slow: Some(60), ..Default::default() })?;
        assert_eq!((plan.symbol.as_str(), plan.strategy.fast, plan.strategy.slow, plan.quantity_lots), ("BTCUSDT", 20, 60, 50));
        assert!(panel.plan(RunRequest { slow: Some(20), ..Default::default() }).is_err());
        assert!(panel.plan(RunRequest { quantity_lots: Some(1_000_001), ..Default::default() }).is_err());
        Ok(())
    }
}
