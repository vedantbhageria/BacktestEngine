pub mod history;
pub mod look_back;
pub mod indicators;
pub mod rolling;
pub mod indicator_plan;
pub mod derived;
pub mod spsc;
pub mod event_engine;
pub mod market;
pub mod order;
pub mod execution;
pub mod margin;
pub mod portfolio;
pub mod risk;
pub mod sandbox;

mod active_slots;

/// Compiles the examples of the guide.
#[cfg(doctest)]
#[doc = include_str!("../docs/custom-indicators.md")]
struct CustomIndicatorGuide;
