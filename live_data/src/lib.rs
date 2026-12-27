//! Live data for strategies, and a recording of it for later backtests.
//!
//!   exchange streams -> Feed -> Hub -> one queue per strategy -> that strategy's thread
//!                                 \-> recorder's queue -> log file -> Parquet
//!
//! A feed adapter turns an exchange's messages into `LiveEvent`s and gives them
//! to a `Feed`, which sorts them. There is no adapter for a real exchange yet.
mod convert;
mod event;
mod feed;
mod hub;
mod recorder;
mod runner;

pub use convert::{Gap, MissingMinutes, Report, convert};
pub use event::{Body, LiveEvent, SCALE};
pub use feed::{Feed, FeedReport, FeedSettings};
pub use hub::{ConnectionStatus, End, FeedError, Hub, Inbox, Offer, Outlet, State, WhenFull};
pub use recorder::{Recorder, RecorderSettings, RecorderStatus, Recording};
pub use runner::{LiveError, OnGap, StrategyRunner};

/// Compiles the example in the README.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
