//! Names the part of the program that an error came from.

use serde::Serialize;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage { Settings, Queue, Data, Sandbox, Strategy, Replay, Results, Charts }

impl fmt::Display for Stage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Stage::Settings => "settings", Stage::Queue => "queue", Stage::Data => "data", Stage::Sandbox => "sandbox", Stage::Strategy => "strategy",
            Stage::Replay => "replay", Stage::Results => "results", Stage::Charts => "charts",
        })
    }
}

#[derive(Debug)]
pub struct Failure { pub stage: Stage, pub error: anyhow::Error }

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{:#}", self.error) }
}

pub type Staged<T> = Result<T, Failure>;

pub trait At<T> { fn at(self, stage: Stage) -> Staged<T>; }

impl<T, E: Into<anyhow::Error>> At<T> for Result<T, E> {
    fn at(self, stage: Stage) -> Staged<T> { self.map_err(|error| Failure { stage, error: error.into() }) }
}
