//! Turns the sandbox dials into the engine's own simulation settings.

use anyhow::{Context, Result, ensure};
use backtest_engine::execution::{CandleModel, ExecutionConfig, ExecutionUnits, LiquidityModel, MarketTimeInForce,
                                 RestingLimitModel, SlippageModel, SpreadModel};
use backtest_engine::margin::{MarginModel, Money};
use backtest_engine::market::InstrumentId;
use backtest_engine::portfolio::{CashCheckConfig, CashShortfallPolicy, CollateralAccount, CollateralMode, InstrumentRisk, PortfolioConfig};
use backtest_engine::risk::RiskLimits;
use backtest_engine::sandbox::{CommunicationSettings, ExecutionConditions, SandboxSettings};
use backtest_engine::spsc::WaitPolicy;
use crate::control_panel::{EngineSettings, FillAt, LimitFill, Margin, QueueWait, Remainder, SandboxDials, whole};

/// Money units per currency unit. One price tick times one lot is one unit.
pub fn money_scale(dials: &SandboxDials) -> Result<Money> {
    let units = &dials.instrument;
    ensure!(units.price_tick > 0.0 && units.quantity_lot > 0.0, "sandbox.instrument.price_tick and quantity_lot must be positive");
    let scale = whole(1.0 / (units.price_tick * units.quantity_lot)).filter(|&scale| scale > 0)
        .context("sandbox.instrument: price_tick times quantity_lot must divide 1 evenly")?;
    Ok(scale.into())
}

fn basis_points(name: &str, percent: f64) -> Result<u32> {
    whole(percent * 100.0).and_then(|value| value.try_into().ok())
        .with_context(|| format!("sandbox.{name} must be zero or more, in steps of 0.01"))
}

fn limit(name: &str, value: f64, money_scale: Money) -> Result<Option<Money>> {
    let units = (value * money_scale as f64).round();
    ensure!(value == 0.0 || (1.0..1e30).contains(&units), "sandbox.risk.{name} must be zero, for no limit, or a positive amount");
    Ok((value != 0.0).then_some(units as Money))
}

pub fn build(dials: &SandboxDials, engine: &EngineSettings, instruments: &[InstrumentId]) -> Result<SandboxSettings> {
    let (execution, account, risk, units) = (&dials.execution, &dials.account, &dials.risk, &dials.instrument);
    let money_scale = money_scale(dials)?;
    for (name, percent) in [("spread_percent", execution.spread_percent), ("slippage_percent", execution.slippage_percent)] {
        ensure!((0.0..100.0).contains(&percent), "sandbox.execution.{name} must be from 0 to below 100");
    }
    let participation = execution.volume_participation_percent;
    ensure!(participation > 0.0 && participation <= 100.0, "sandbox.execution.volume_participation_percent must be above 0 and up to 100");
    ensure!((0.0..=86_400_000.0).contains(&execution.latency_ms), "sandbox.execution.latency_ms must be from 0 to one day");
    ensure!(execution.fill_at != FillAt::SameClose || execution.latency_ms == 0.0,
        "sandbox.execution.latency_ms must be 0 when fill_at is same_close, because an order that takes time to arrive misses that close");
    let cash = account.starting_cash * money_scale as f64;
    ensure!(cash > 0.0 && cash < 1e30, "sandbox.account.starting_cash must be positive");
    let fee_bps = basis_points("account.fee_percent", account.fee_percent)?;
    let market_order_buffer_bps = basis_points("account.market_order_buffer_percent", account.market_order_buffer_percent)?;
    let initial_bps = basis_points("account.initial_margin_percent", account.initial_margin_percent)?;
    let maintenance_bps = basis_points("account.maintenance_margin_percent", account.maintenance_margin_percent)?;
    let max_daily_loss_bps = basis_points("risk.max_daily_loss_percent", risk.max_daily_loss_percent)?;
    ensure!(max_daily_loss_bps <= 10_000, "sandbox.risk.max_daily_loss_percent must be at most 100");
    let limits = RiskLimits {
        max_order_value: limit("max_order_value", risk.max_order_value, money_scale)?,
        max_position_value: limit("max_position_value", risk.max_position_value, money_scale)?,
        max_daily_loss_bps: (max_daily_loss_bps > 0).then_some(max_daily_loss_bps),
    };

    let simulator = ExecutionConfig {
        candle: match execution.fill_at {
            FillAt::NextOpen => CandleModel::PreviousVolumeAtOpen,
            FillAt::NextClose => CandleModel::CompletedVolume,
            FillAt::SameClose => CandleModel::SameClose,
        },
        latency_ns: (execution.latency_ms * 1e6).round() as i64,
        spread: SpreadModel::FixedPercent(execution.spread_percent),
        slippage: SlippageModel::FixedPercent(execution.slippage_percent),
        liquidity: LiquidityModel::VolumeParticipation { percent: participation, missing_trade_lots: None },
        market_time_in_force: match execution.unfilled_market_orders {
            Remainder::Cancel => MarketTimeInForce::ImmediateOrCancel,
            Remainder::Keep => MarketTimeInForce::GoodTillCancelled,
        },
        resting_limit: match execution.limit_fill {
            LimitFill::TradeThrough => RestingLimitModel::TradeThrough,
            LimitFill::Touch => RestingLimitModel::Touch,
            LimitFill::QueueAhead => RestingLimitModel::QueueAhead { lots: execution.queue_ahead_lots },
        },
        units: ExecutionUnits { price_tick: units.price_tick, quantity_lot: units.quantity_lot },
        ..ExecutionConfig::default()
    };
    let portfolio = PortfolioConfig {
        accounts: vec![CollateralAccount { name: "Chart sandbox".into(), currency: account.currency.clone(), money_scale,
            initial_cash: cash.round() as Money, mode: CollateralMode::Cross }],
        models: vec![match account.margin {
            Margin::Cash => MarginModel::CashSpot,
            Margin::Fixed => MarginModel::Fixed { initial_bps, maintenance_bps },
        }],
        groups: vec![],
        instruments: instruments.iter().map(|&instrument| InstrumentRisk { instrument, account: 0, model: 0,
            price_tick: units.price_tick, tick_lot_value: 1, fee_bps, market_order_buffer_bps }).collect(),
    };
    Ok(SandboxSettings {
        execution_conditions: ExecutionConditions { simulator, cash_checks: CashCheckConfig {
            shortfall: match account.cash_shortfall {
                Remainder::Cancel => CashShortfallPolicy::CancelRemainder,
                Remainder::Keep => CashShortfallPolicy::RetainRemainder,
            }, ..CashCheckConfig::default()
        } },
        portfolio_and_margin: Some(portfolio),
        risk_limits: vec![limits],
        communication: CommunicationSettings {
            timestamps_per_block: engine.timestamps_per_block, queue_blocks: engine.queue_blocks,
            waiting: match engine.queue_wait {
                QueueWait::Adaptive => WaitPolicy::Adaptive { spin_attempts: engine.queue_spin_attempts, yield_attempts: engine.queue_yield_attempts },
                QueueWait::Spin => WaitPolicy::Spin,
                QueueWait::Yield => WaitPolicy::Yield,
            },
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control_panel::{RiskDials, Settings};

    // The values that were spread over the server before the control panel existed.
    #[test]
    fn default_dials_match_the_original_sandbox() -> Result<()> {
        let settings = Settings::default();
        let built = build(&settings.sandbox, &settings.engine, &[InstrumentId::new(0, 0)])?;
        assert_eq!(built.execution_conditions, ExecutionConditions {
            simulator: ExecutionConfig {
                candle: CandleModel::PreviousVolumeAtOpen, latency_ns: 0,
                liquidity: LiquidityModel::VolumeParticipation { percent: 10.0, missing_trade_lots: None },
                market_time_in_force: MarketTimeInForce::ImmediateOrCancel,
                units: ExecutionUnits { price_tick: 0.00000001, quantity_lot: 0.001 },
                ..ExecutionConfig::default()
            }, ..ExecutionConditions::default()
        });
        assert_eq!(built.communication, CommunicationSettings::default());
        let portfolio = built.portfolio_and_margin.unwrap();
        let (account, risk) = (&portfolio.accounts[0], &portfolio.instruments[0]);
        assert_eq!((account.money_scale, account.initial_cash), (100_000_000_000, 100_000 * 100_000_000_000));
        assert_eq!((risk.price_tick, risk.tick_lot_value, risk.fee_bps, risk.market_order_buffer_bps), (0.00000001, 1, 10, 600));
        assert!(matches!(portfolio.models[..], [MarginModel::CashSpot]));
        assert_eq!(built.risk_limits, [RiskLimits::default()]);
        Ok(())
    }

    #[test]
    fn risk_limits_keep_their_exact_amounts() -> Result<()> {
        let mut settings = Settings::default();
        settings.sandbox.risk = RiskDials { max_order_value: 2_500.5, max_position_value: 10_000.0, max_daily_loss_percent: 2.35 };
        let built = build(&settings.sandbox, &settings.engine, &[InstrumentId::new(0, 0)])?;
        assert_eq!(built.risk_limits, [RiskLimits { max_order_value: Some(250_050_000_000_000), max_position_value: Some(1_000_000_000_000_000),
            max_daily_loss_bps: Some(235) }]);
        Ok(())
    }
}
