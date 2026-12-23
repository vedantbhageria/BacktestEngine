//! Identical latest-market-state schema and workloads for the two replay datasets.
//! All state is fixed-size, cache-aligned and initialized before timing.

use anyhow::{Result, ensure};
use serde::Serialize;
use std::hint::black_box;
use std::mem::size_of;
use std::path::Path;
use std::time::Instant;

pub const INSTRUMENTS: usize = 100;
const LANES: usize = 8;
const BLOCKS: usize = INSTRUMENTS.div_ceil(LANES);

#[derive(Clone, Copy, Default)]
pub struct BarState {
    pub timestamp_ns: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Clone, Copy, Default)]
pub struct TradeState {
    pub timestamp_ns: i64,
    pub price: f64,
    pub quantity: f64,
}

// Quote fields are reserved in all layouts. Neither input dataset includes
// quote updates, so the timed paths leave them untouched.
#[derive(Clone, Copy, Default)]
struct QuoteState {
    timestamp_ns: i64,
    bid: f64,
    ask: f64,
    bid_size: f64,
    ask_size: f64,
}

#[derive(Clone, Copy, Default)]
struct InstrumentState {
    bar: BarState,
    trade: TradeState,
    quote: QuoteState,
    snapshot: u64,
}

#[derive(Clone, Copy)]
pub enum PriceField { Close, Trade }

#[derive(Clone, Copy)]
pub enum Workload { Local, CrossSection }

impl Workload {
    pub fn name(self) -> &'static str {
        match self { Self::Local => "local", Self::CrossSection => "cross_section" }
    }
    pub fn scan(self) -> bool { matches!(self, Self::CrossSection) }
}

pub trait Layout {
    fn new() -> Self;
    fn update_bar(&mut self, id: usize, value: BarState, snapshot: u64);
    fn update_trade(&mut self, id: usize, value: TradeState, snapshot: u64);
    fn bar(&self, id: usize) -> (BarState, u64);
    fn trade(&self, id: usize) -> (TradeState, u64);
    fn count_above(&self, field: PriceField, threshold: f64) -> usize;
    fn state_checksum(&self) -> u64;
}

#[repr(align(64))]
struct Aos([InstrumentState; INSTRUMENTS]);

impl Layout for Aos {
    fn new() -> Self { Self([InstrumentState::default(); INSTRUMENTS]) }
    #[inline(always)]
    fn update_bar(&mut self, id: usize, value: BarState, snapshot: u64) {
        self.0[id].bar = value;
        self.0[id].snapshot = snapshot;
    }
    #[inline(always)]
    fn update_trade(&mut self, id: usize, value: TradeState, snapshot: u64) {
        self.0[id].trade = value;
        self.0[id].snapshot = snapshot;
    }
    #[inline(always)]
    fn bar(&self, id: usize) -> (BarState, u64) { (self.0[id].bar, self.0[id].snapshot) }
    #[inline(always)]
    fn trade(&self, id: usize) -> (TradeState, u64) { (self.0[id].trade, self.0[id].snapshot) }
    #[inline]
    fn count_above(&self, field: PriceField, threshold: f64) -> usize {
        match field {
            PriceField::Close => self.0.iter().map(|s| usize::from(s.bar.close > threshold)).sum(),
            PriceField::Trade => self.0.iter().map(|s| usize::from(s.trade.price > threshold)).sum(),
        }
    }
    fn state_checksum(&self) -> u64 {
        self.0.iter().enumerate().map(|(id, state)| instrument_checksum(id, *state)).fold(0, u64::wrapping_add)
    }
}

// A single column block is shared by the SoA and tiled AoSoA implementations.
// Every 8-instrument tile occupies an integral number of 64-byte cache lines.
#[repr(align(64))]
struct Columns<const N: usize> {
    bar_time: [i64; N],
    open: [f64; N],
    high: [f64; N],
    low: [f64; N],
    close: [f64; N],
    volume: [f64; N],
    trade_time: [i64; N],
    trade_price: [f64; N],
    trade_quantity: [f64; N],
    quote_time: [i64; N],
    bid: [f64; N],
    ask: [f64; N],
    bid_size: [f64; N],
    ask_size: [f64; N],
    snapshot: [u64; N],
}

impl<const N: usize> Columns<N> {
    fn new() -> Self {
        Self {
            bar_time: [0; N], open: [0.0; N], high: [0.0; N], low: [0.0; N],
            close: [0.0; N], volume: [0.0; N], trade_time: [0; N],
            trade_price: [0.0; N], trade_quantity: [0.0; N], quote_time: [0; N],
            bid: [0.0; N], ask: [0.0; N], bid_size: [0.0; N], ask_size: [0.0; N], snapshot: [0; N],
        }
    }
    #[inline(always)]
    fn update_bar(&mut self, id: usize, value: BarState, snapshot: u64) {
        self.bar_time[id] = value.timestamp_ns;
        self.open[id] = value.open;
        self.high[id] = value.high;
        self.low[id] = value.low;
        self.close[id] = value.close;
        self.volume[id] = value.volume;
        self.snapshot[id] = snapshot;
    }
    #[inline(always)]
    fn update_trade(&mut self, id: usize, value: TradeState, snapshot: u64) {
        self.trade_time[id] = value.timestamp_ns;
        self.trade_price[id] = value.price;
        self.trade_quantity[id] = value.quantity;
        self.snapshot[id] = snapshot;
    }
    #[inline(always)]
    fn bar(&self, id: usize) -> (BarState, u64) {
        (BarState {
            timestamp_ns: self.bar_time[id], open: self.open[id], high: self.high[id],
            low: self.low[id], close: self.close[id], volume: self.volume[id],
        }, self.snapshot[id])
    }
    #[inline(always)]
    fn trade(&self, id: usize) -> (TradeState, u64) {
        (TradeState {
            timestamp_ns: self.trade_time[id], price: self.trade_price[id], quantity: self.trade_quantity[id],
        }, self.snapshot[id])
    }
    #[inline]
    fn count_above(&self, field: PriceField, len: usize, threshold: f64) -> usize {
        let prices = match field { PriceField::Close => &self.close, PriceField::Trade => &self.trade_price };
        prices[..len].iter().map(|price| usize::from(*price > threshold)).sum()
    }
    fn record(&self, id: usize) -> InstrumentState {
        InstrumentState {
            bar: self.bar(id).0, trade: self.trade(id).0, snapshot: self.snapshot[id],
            quote: QuoteState {
                timestamp_ns: self.quote_time[id], bid: self.bid[id], ask: self.ask[id],
                bid_size: self.bid_size[id], ask_size: self.ask_size[id],
            },
        }
    }
}

struct Soa(Columns<INSTRUMENTS>);

impl Layout for Soa {
    fn new() -> Self { Self(Columns::new()) }
    #[inline(always)]
    fn update_bar(&mut self, id: usize, value: BarState, snapshot: u64) { self.0.update_bar(id, value, snapshot); }
    #[inline(always)]
    fn update_trade(&mut self, id: usize, value: TradeState, snapshot: u64) { self.0.update_trade(id, value, snapshot); }
    #[inline(always)]
    fn bar(&self, id: usize) -> (BarState, u64) { self.0.bar(id) }
    #[inline(always)]
    fn trade(&self, id: usize) -> (TradeState, u64) { self.0.trade(id) }
    #[inline]
    fn count_above(&self, field: PriceField, threshold: f64) -> usize { self.0.count_above(field, INSTRUMENTS, threshold) }
    fn state_checksum(&self) -> u64 {
        (0..INSTRUMENTS).map(|id| instrument_checksum(id, self.0.record(id))).fold(0, u64::wrapping_add)
    }
}

struct Aosoa([Columns<LANES>; BLOCKS]);

impl Layout for Aosoa {
    fn new() -> Self { Self(std::array::from_fn(|_| Columns::new())) }
    #[inline(always)]
    fn update_bar(&mut self, id: usize, value: BarState, snapshot: u64) {
        self.0[id / LANES].update_bar(id % LANES, value, snapshot);
    }
    #[inline(always)]
    fn update_trade(&mut self, id: usize, value: TradeState, snapshot: u64) {
        self.0[id / LANES].update_trade(id % LANES, value, snapshot);
    }
    #[inline(always)]
    fn bar(&self, id: usize) -> (BarState, u64) { self.0[id / LANES].bar(id % LANES) }
    #[inline(always)]
    fn trade(&self, id: usize) -> (TradeState, u64) { self.0[id / LANES].trade(id % LANES) }
    #[inline]
    fn count_above(&self, field: PriceField, threshold: f64) -> usize {
        self.0.iter().enumerate().map(|(block, columns)| {
            columns.count_above(field, (INSTRUMENTS - block * LANES).min(LANES), threshold)
        }).sum()
    }
    fn state_checksum(&self) -> u64 {
        (0..INSTRUMENTS).map(|id| instrument_checksum(id, self.0[id / LANES].record(id % LANES))).fold(0, u64::wrapping_add)
    }
}

#[inline(always)]
pub fn bar_checksum(value: BarState, snapshot: u64) -> u64 {
    value.timestamp_ns as u64 ^ value.open.to_bits().rotate_left(5) ^ value.high.to_bits().rotate_left(11)
        ^ value.low.to_bits().rotate_left(17) ^ value.close.to_bits().rotate_left(23)
        ^ value.volume.to_bits().rotate_left(29) ^ snapshot.rotate_left(37)
}

#[inline(always)]
pub fn trade_checksum(value: TradeState, snapshot: u64) -> u64 {
    value.timestamp_ns as u64 ^ value.price.to_bits().rotate_left(11)
        ^ value.quantity.to_bits().rotate_left(23) ^ snapshot.rotate_left(37)
}

fn instrument_checksum(id: usize, state: InstrumentState) -> u64 {
    (bar_checksum(state.bar, state.snapshot) ^ trade_checksum(state.trade, 0)
        ^ state.quote.timestamp_ns as u64 ^ state.quote.bid.to_bits().rotate_left(5)
        ^ state.quote.ask.to_bits().rotate_left(11) ^ state.quote.bid_size.to_bits().rotate_left(17)
        ^ state.quote.ask_size.to_bits().rotate_left(23)).rotate_left(id as u32 % 64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReplayResult {
    pub events: usize,
    pub timestamps: usize,
    pub local_checksum: u64,
    pub scan_checksum: u64,
}

pub trait Replay {
    fn replay<L: Layout>(&self, state: &mut L, workload: Workload) -> ReplayResult;
}

#[derive(Serialize)]
struct Measurement {
    layout: &'static str,
    workload: &'static str,
    seconds: f64,
    state_bytes: usize,
    final_state_checksum: u64,
    replay: ReplayResult,
}

fn measure<L: Layout>(input: &impl Replay, workload: Workload, layout: &'static str) -> Measurement {
    let mut state = L::new();
    black_box(&mut state);
    let started = Instant::now();
    let replay = black_box(input.replay(&mut state, workload));
    let seconds = started.elapsed().as_secs_f64();
    let final_state_checksum = black_box(state.state_checksum());
    Measurement { layout, workload: workload.name(), seconds, state_bytes: size_of::<L>(), final_state_checksum, replay }
}

pub fn benchmark(input: &impl Replay, dataset: &str, events: usize, timestamps: usize, report: &Path) -> Result<()> {
    ensure!(!report.exists(), "Report already exists");
    let layouts = ["aos", "soa", "aosoa8"];
    let mut measurements = Vec::new();
    // Compare all three layouts on both access patterns in rotated order.
    for workload in [Workload::Local, Workload::CrossSection] {
        let mut expected = None;
        for round in 0..5 {
            for offset in 0..layouts.len() {
                let layout = layouts[(round + offset) % layouts.len()];
                let measurement = match layout {
                    "aos" => measure::<Aos>(input, workload, layout),
                    "soa" => measure::<Soa>(input, workload, layout),
                    "aosoa8" => measure::<Aosoa>(input, workload, layout),
                    _ => unreachable!(),
                };
                ensure!(measurement.replay.events == events && measurement.replay.timestamps == timestamps, "Incomplete replay");
                let result = (measurement.replay, measurement.final_state_checksum);
                if let Some(previous) = expected { ensure!(result == previous, "Market state or strategy reads differ by layout"); }
                else { expected = Some(result); }
                println!("{} | round {} | {layout} | {:9.3} ms | {} state bytes",
                         workload.name(), round + 1, measurement.seconds * 1000.0, measurement.state_bytes);
                measurements.push(measurement);
            }
        }
    }
    std::fs::write(report, serde_json::to_string_pretty(&serde_json::json!({
        "dataset": dataset, "instruments": INSTRUMENTS, "events": events, "timestamps": timestamps,
        "aosoa_block_width": LANES, "rounds": 5,
        "state_schema": "OHLCV and bar timestamp; last trade price, quantity, timestamp; bid/ask prices and quantities, quote timestamp; snapshot handle",
        "memory_scope": "allocated fixed market state including alignment and padding, excluding input data and indicator snapshots",
        "local_workload": "apply all updates for each timestamp, then read updated instruments",
        "cross_section_workload": "local workload plus count prices above threshold across all instruments at every timestamp",
        "measurements": measurements
    }))?)?;
    println!("All layouts reproduced identical results. Report: {}", report.display());
    Ok(())
}
