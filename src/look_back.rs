//! Past snapshots for strategies.
//!
//! The indicator producer keeps its own histories, but it runs ahead of the
//! strategy, so those may already hold future prices. This history belongs to
//! the consumer and only receives an observation once the strategy may see it.

use crate::history::{Bar, BarHistory};
use crate::indicator_plan::IndicatorValue;
use crate::market::{InstrumentId, MarketRegistry};
use std::num::NonZeroUsize;

/// One earlier observation, as the strategy saw it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PastSnapshot<'a> {
    /// A trade has its price in all four price fields.
    pub bar: Bar,
    pub indicators: &'a [IndicatorValue],
}

struct InstrumentPast {
    bars: BarHistory,
    /// One row of indicator values per retained bar, overwritten in a circle.
    indicators: Box<[IndicatorValue]>,
    next: usize,
}

pub(crate) struct LookBack {
    markets: Vec<Vec<InstrumentPast>>,
    indicator_count: usize,
}

impl LookBack {
    /// Keeps the newest observation and `observations` before it.
    pub fn new(registry: &MarketRegistry, observations: usize, indicator_count: usize) -> Option<Self> {
        if observations == 0 { return None; }
        let rows = observations.checked_add(1).and_then(NonZeroUsize::new).expect("Look-back capacity overflow");
        let values = rows.get().checked_mul(indicator_count).expect("Look-back capacity overflow");
        let markets = registry.markets().iter().map(|market| (0..market.len()).map(|_| InstrumentPast {
            bars: BarHistory::new(rows), indicators: vec![IndicatorValue::Unavailable; values].into_boxed_slice(), next: 0,
        }).collect()).collect();
        Some(Self { markets, indicator_count })
    }

    #[inline]
    pub fn push(&mut self, instrument: InstrumentId, bar: Bar, indicators: &[IndicatorValue]) {
        let past = &mut self.markets[instrument.market as usize][instrument.slot as usize];
        let start = past.next * self.indicator_count;
        past.indicators[start..start + self.indicator_count].copy_from_slice(indicators);
        past.next += 1;
        if past.next == past.bars.capacity() { past.next = 0; }
        past.bars.push(bar);
    }

    pub fn past(&self, instrument: InstrumentId, ago: usize) -> Option<PastSnapshot<'_>> {
        let past = self.instrument(instrument)?;
        let bar = past.bars.bar(ago)?;
        let rows = past.bars.capacity();
        // `ago` is below `rows` here, so this cannot go negative.
        let start = (past.next + rows - 1 - ago) % rows * self.indicator_count;
        Some(PastSnapshot { bar, indicators: &past.indicators[start..start + self.indicator_count] })
    }

    pub fn bars(&self, instrument: InstrumentId) -> Option<&BarHistory> { Some(&self.instrument(instrument)?.bars) }

    fn instrument(&self, instrument: InstrumentId) -> Option<&InstrumentPast> {
        self.markets.get(instrument.market as usize)?.get(instrument.slot as usize)
    }
}
