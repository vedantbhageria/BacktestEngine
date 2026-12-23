//! Configurable, integer-valued margin policies. Rates are basis points;
//! currency amounts are signed fixed-point minor units.

pub type Money = i128;
pub type AccountId = usize;
pub type MarginModelId = usize;
pub const MAX_RISK_SCENARIOS: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortfolioError {
    InvalidConfiguration,
    UnknownInstrument,
    UnknownAccount,
    UnknownReservation,
    MissingMark,
    InvalidPrice,
    InvalidQuantity,
    InsufficientCash,
    InsufficientPosition,
    InsufficientMargin,
    ArithmeticOverflow,
    InconsistentReport,
}

impl std::fmt::Display for PortfolioError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for PortfolioError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarginTier {
    /// Cumulative notional boundary in account money units. The last tier
    /// has no upper boundary. Rates apply progressively to each bracket.
    pub upper_notional: Option<Money>,
    pub initial_bps: u32,
    pub maintenance_bps: u32,
}

#[derive(Debug, Clone)]
pub enum MarginModel {
    CashSpot,
    Fixed { initial_bps: u32, maintenance_bps: u32 },
    Tiered { tiers: Vec<MarginTier> },
    Portfolio {
        group: usize,
        initial_shocks_bps: Vec<i32>,
        maintenance_shocks_bps: Vec<i32>,
        initial_floor_bps: u32,
        maintenance_floor_bps: u32,
    },
}

#[derive(Debug, Clone, Copy)]
pub struct PortfolioMarginGroup {
    pub account: AccountId,
    pub scenarios: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MarginRequirement {
    pub initial: Money,
    pub maintenance: Money,
}

#[derive(Clone, Copy)]
struct GroupState {
    initial_pnl: [Money; MAX_RISK_SCENARIOS],
    maintenance_pnl: [Money; MAX_RISK_SCENARIOS],
    initial_floor: Money,
    maintenance_floor: Money,
    requirement: MarginRequirement,
}

impl Default for GroupState {
    fn default() -> Self {
        Self {
            initial_pnl: [0; MAX_RISK_SCENARIOS], maintenance_pnl: [0; MAX_RISK_SCENARIOS],
            initial_floor: 0, maintenance_floor: 0, requirement: MarginRequirement::default(),
        }
    }
}

struct RiskGroup {
    config: PortfolioMarginGroup,
    state: GroupState,
}

pub(crate) struct MarginChange {
    pub initial_delta: Money,
    pub maintenance_delta: Money,
    group: Option<(usize, GroupState)>,
}

/// Incremental scenario totals are isolated by collateral account and group.
/// A position update touches only its own configured policy and scenario vector.
pub struct MarginEngine {
    models: Vec<MarginModel>,
    groups: Vec<RiskGroup>,
}

pub(crate) fn add(a: Money, b: Money) -> Result<Money, PortfolioError> {
    a.checked_add(b).ok_or(PortfolioError::ArithmeticOverflow)
}
pub(crate) fn sub(a: Money, b: Money) -> Result<Money, PortfolioError> {
    a.checked_sub(b).ok_or(PortfolioError::ArithmeticOverflow)
}
pub(crate) fn mul(a: Money, b: Money) -> Result<Money, PortfolioError> {
    a.checked_mul(b).ok_or(PortfolioError::ArithmeticOverflow)
}
pub(crate) fn absolute(value: Money) -> Result<Money, PortfolioError> {
    value.checked_abs().ok_or(PortfolioError::ArithmeticOverflow)
}

/// Nonnegative rates round toward greater collateral requirements or fees.
pub(crate) fn rate_ceil(amount: Money, bps: u32) -> Result<Money, PortfolioError> {
    debug_assert!(amount >= 0);
    let rate = Money::from(bps);
    let whole = mul(amount / 10_000, rate)?;
    let remainder = mul(amount % 10_000, rate)?;
    add(whole, remainder / 10_000 + Money::from(remainder % 10_000 != 0))
}

fn signed_rate(amount: Money, bps: i32) -> Result<Money, PortfolioError> {
    let rate = Money::from(bps);
    add(mul(amount.div_euclid(10_000), rate)?, mul(amount.rem_euclid(10_000), rate)?.div_euclid(10_000))
}

fn requirement(model: &MarginModel, notional: Money) -> Result<MarginRequirement, PortfolioError> {
    match model {
        MarginModel::CashSpot => Ok(MarginRequirement::default()),
        MarginModel::Fixed { initial_bps, maintenance_bps } => {
            Ok(MarginRequirement { initial: rate_ceil(notional, *initial_bps)?, maintenance: rate_ceil(notional, *maintenance_bps)? })
        }
        MarginModel::Tiered { tiers } => {
            let mut requirement = MarginRequirement::default();
            let mut lower = 0;
            for tier in tiers {
                let upper = notional.min(tier.upper_notional.unwrap_or(notional));
                let bracket = sub(upper, lower)?;
                requirement.initial = add(requirement.initial, rate_ceil(bracket, tier.initial_bps)?)?;
                requirement.maintenance = add(requirement.maintenance, rate_ceil(bracket, tier.maintenance_bps)?)?;
                if upper == notional { break; }
                lower = upper;
            }
            Ok(requirement)
        }
        MarginModel::Portfolio { .. } => Err(PortfolioError::InvalidConfiguration),
    }
}

impl MarginEngine {
    pub fn new(models: Vec<MarginModel>, groups: Vec<PortfolioMarginGroup>, account_count: usize) -> Result<Self, PortfolioError> {
        if groups.iter().any(|group| group.account >= account_count || group.scenarios == 0 || group.scenarios > MAX_RISK_SCENARIOS) {
            return Err(PortfolioError::InvalidConfiguration);
        }
        for model in &models {
            let valid = match model {
                MarginModel::CashSpot => true,
                MarginModel::Fixed { initial_bps, maintenance_bps } => initial_bps >= maintenance_bps,
                MarginModel::Tiered { tiers } => {
                    let mut lower = 0;
                    !tiers.is_empty() && tiers.iter().enumerate().all(|(index, tier)| {
                        if tier.initial_bps < tier.maintenance_bps { return false; }
                        match tier.upper_notional {
                            Some(upper) if index + 1 < tiers.len() && upper > lower => { lower = upper; true }
                            None if index + 1 == tiers.len() => true,
                            _ => false,
                        }
                    })
                }
                MarginModel::Portfolio { group, initial_shocks_bps, maintenance_shocks_bps, initial_floor_bps, maintenance_floor_bps } => {
                    groups.get(*group).is_some_and(|group| {
                        initial_shocks_bps.len() == group.scenarios && maintenance_shocks_bps.len() == group.scenarios
                            && initial_floor_bps >= maintenance_floor_bps
                    })
                }
            };
            if !valid { return Err(PortfolioError::InvalidConfiguration); }
        }
        Ok(Self { models, groups: groups.into_iter().map(|config| RiskGroup { config, state: GroupState::default() }).collect() })
    }

    pub fn model(&self, id: MarginModelId) -> Option<&MarginModel> { self.models.get(id) }

    pub(crate) fn validate_account(&self, model: MarginModelId, account: AccountId) -> Result<(), PortfolioError> {
        let model = self.model(model).ok_or(PortfolioError::InvalidConfiguration)?;
        if let MarginModel::Portfolio { group, .. } = model {
            if self.groups[*group].config.account != account { return Err(PortfolioError::InvalidConfiguration); }
        }
        Ok(())
    }

    /// Exposure is signed marked notional. Previewing a group change copies its
    /// bounded scenario vector, so failed accounting does not mutate risk state.
    pub(crate) fn preview(&self, model: MarginModelId, old: Money, new: Money) -> Result<MarginChange, PortfolioError> {
        if old == new {
            return Ok(MarginChange { initial_delta: 0, maintenance_delta: 0, group: None });
        }
        match &self.models[model] {
            MarginModel::Portfolio { group, initial_shocks_bps, maintenance_shocks_bps, initial_floor_bps, maintenance_floor_bps } => {
                let risk = &self.groups[*group];
                let mut next = risk.state;
                for index in 0..risk.config.scenarios {
                    next.initial_pnl[index] = add(next.initial_pnl[index], sub(signed_rate(new, initial_shocks_bps[index])?, signed_rate(old, initial_shocks_bps[index])?)?)?;
                    next.maintenance_pnl[index] = add(next.maintenance_pnl[index], sub(signed_rate(new, maintenance_shocks_bps[index])?, signed_rate(old, maintenance_shocks_bps[index])?)?)?;
                }
                next.initial_floor = add(next.initial_floor, sub(rate_ceil(absolute(new)?, *initial_floor_bps)?, rate_ceil(absolute(old)?, *initial_floor_bps)?)?)?;
                next.maintenance_floor = add(next.maintenance_floor, sub(rate_ceil(absolute(new)?, *maintenance_floor_bps)?, rate_ceil(absolute(old)?, *maintenance_floor_bps)?)?)?;
                let initial_loss = sub(0, (*next.initial_pnl[..risk.config.scenarios].iter().min().unwrap()).min(0))?;
                let maintenance_loss = sub(0, (*next.maintenance_pnl[..risk.config.scenarios].iter().min().unwrap()).min(0))?;
                let maintenance = maintenance_loss.max(next.maintenance_floor);
                next.requirement = MarginRequirement { initial: initial_loss.max(next.initial_floor).max(maintenance), maintenance };
                Ok(MarginChange {
                    initial_delta: sub(next.requirement.initial, risk.state.requirement.initial)?,
                    maintenance_delta: sub(next.requirement.maintenance, risk.state.requirement.maintenance)?,
                    group: Some((*group, next)),
                })
            }
            model => {
                let old_margin = requirement(model, absolute(old)?)?;
                let new_margin = requirement(model, absolute(new)?)?;
                Ok(MarginChange { initial_delta: sub(new_margin.initial, old_margin.initial)?,
                                  maintenance_delta: sub(new_margin.maintenance, old_margin.maintenance)?, group: None })
            }
        }
    }

    pub(crate) fn commit(&mut self, change: MarginChange) {
        if let Some((group, state)) = change.group { self.groups[group].state = state; }
    }

    /// Pending orders in an additive model reserve the extra worst-case side
    /// exposure. Portfolio groups reserve an unhedged scenario/floor bound for
    /// pending lots, including orders that could remove an existing hedge.
    pub(crate) fn pending(&self, model: MarginModelId, quantity: Money, buy: Money, sell: Money,
                          mark: Money, pending_price: Money, tick_lot_value: Money) -> Result<Money, PortfolioError> {
        if buy == 0 && sell == 0 { return Ok(0); }
        let risk_price = mark.max(pending_price);
        match &self.models[model] {
            MarginModel::CashSpot => Ok(0),
            MarginModel::Portfolio { initial_shocks_bps, maintenance_shocks_bps, initial_floor_bps, maintenance_floor_bps, .. } => {
                let rate = initial_shocks_bps.iter().chain(maintenance_shocks_bps).map(|shock| shock.unsigned_abs())
                    .max().unwrap_or(0).max(*initial_floor_bps).max(*maintenance_floor_bps);
                rate_ceil(mul(mul(buy.max(sell), risk_price)?, tick_lot_value)?, rate)
            }
            model => {
                let current = absolute(quantity)?;
                let worst = absolute(add(quantity, buy)?)?.max(absolute(sub(quantity, sell)?)?);
                if worst <= current { return Ok(0); }
                let current_notional = mul(mul(current, mark)?, tick_lot_value)?;
                let worst_notional = mul(mul(worst, risk_price)?, tick_lot_value)?;
                Ok(sub(requirement(model, worst_notional)?.initial, requirement(model, current_notional)?.initial)?.max(0))
            }
        }
    }
}
