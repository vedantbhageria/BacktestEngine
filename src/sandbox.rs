//! Configuration for a historical or live-testing strategy instance.
//! These sections also define the planned Sandbox Settings UI groups.

use crate::event_engine::{CentralEventEngine, SnapshotBlock, SnapshotBlockProducer, Strategy,
                          DEFAULT_EVENT_BLOCK_CAPACITY, DEFAULT_TIMESTAMPS_PER_BLOCK, event_block_channel_with_wait};
use crate::execution::{CandleModel, ExecutionConfig, ExecutionError, ExecutionSimulator};
use crate::market::MarketRegistry;
use crate::portfolio::{CashCheckConfig, PortfolioConfig};
use crate::risk::RiskLimits;
use crate::spsc::{Consumer, InvalidCapacity, WaitPolicy, DEFAULT_WAIT_POLICY};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutionConditions {
    pub simulator: ExecutionConfig,
    pub cash_checks: CashCheckConfig,
}

impl Default for ExecutionConditions {
    fn default() -> Self {
        Self {
            simulator: ExecutionConfig { candle: CandleModel::PreviousVolumeAtOpen, ..ExecutionConfig::default() },
            cash_checks: CashCheckConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommunicationSettings {
    pub timestamps_per_block: usize,
    pub queue_blocks: usize,
    pub waiting: WaitPolicy,
}

impl Default for CommunicationSettings {
    fn default() -> Self {
        Self { timestamps_per_block: DEFAULT_TIMESTAMPS_PER_BLOCK, queue_blocks: DEFAULT_EVENT_BLOCK_CAPACITY, waiting: DEFAULT_WAIT_POLICY }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SandboxSettings {
    pub execution_conditions: ExecutionConditions,
    pub portfolio_and_margin: Option<PortfolioConfig>,
    /// One entry for each account, in the same order. An empty list turns all limits off.
    pub risk_limits: Vec<RiskLimits>,
    pub communication: CommunicationSettings,
}

impl SandboxSettings {
    pub fn create_engine<S: Strategy>(&self, registry: &MarketRegistry, indicator_count: usize, strategy: S)
        -> Result<(CentralEventEngine<S>, ExecutionSimulator), ExecutionError>
    {
        let mut engine = match &self.portfolio_and_margin {
            Some(config) => CentralEventEngine::with_portfolio_and_cash_checks(registry, indicator_count, strategy,
                config.clone(), self.execution_conditions.cash_checks).map_err(crate::event_engine::EventError::from)?,
            None => CentralEventEngine::new(registry, indicator_count, strategy),
        };
        engine.set_risk_limits(&self.risk_limits).map_err(crate::event_engine::EventError::from)?;
        let simulator = ExecutionSimulator::new(registry, self.execution_conditions.simulator)?;
        Ok((engine, simulator))
    }

    pub fn event_channel(&self, max_events_per_timestamp: usize, indicator_count: usize)
        -> Result<(SnapshotBlockProducer, Consumer<SnapshotBlock>), InvalidCapacity>
    {
        event_block_channel_with_wait(self.communication.queue_blocks, self.communication.timestamps_per_block,
            max_events_per_timestamp, indicator_count, self.communication.waiting)
    }
}
