//! The list of strategies. To add one: write its file with `check`,
//! `indicators` and a `Recorded` type, name it in `StrategyName`, and add it
//! to both matches below.

use anyhow::Result;
use std::path::Path;
use crate::control_panel::{RunPlan, StrategyName, StrategySettings};
use crate::data_manager::MarketData;
use crate::ema_crossover::{self, EmaCrossover};
use crate::recorder::Recorder;
use crate::replay::{self, Replayed};
use crate::stage::{At, Stage, Staged};

pub fn check(settings: &StrategySettings) -> Result<()> {
    match settings.name { StrategyName::EmaCrossover => ema_crossover::check(settings) }
}

/// Each arm compiles its own replay loop, so calls into a strategy stay direct.
pub fn run(plan: &RunPlan, data: MarketData, recorder: Recorder, scratch: &Path) -> Staged<Replayed> {
    match plan.strategy.name {
        StrategyName::EmaCrossover => {
            let indicators = ema_crossover::indicators(&plan.strategy).at(Stage::Strategy)?;
            let strategy = EmaCrossover::new(&plan.strategy, plan.quantity_lots, data.candles.len(), recorder);
            replay::run(plan, data, &indicators, strategy, scratch)
        }
    }
}
