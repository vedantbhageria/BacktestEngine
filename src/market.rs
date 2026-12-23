//! Fixed, per-market instrument registries and structure-of-arrays market state.

use crate::history::Bar;
use crate::indicator_plan::IndicatorValue;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub type MarketId = u32;
pub type InstrumentSlot = u32;

/// Market-local slots are assigned at initialization and remain stable for the
/// lifetime of a strategy instance. A pair fits in eight bytes on the event queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct InstrumentId {
    pub market: MarketId,
    pub slot: InstrumentSlot,
}

impl InstrumentId {
    pub const fn new(market: MarketId, slot: InstrumentSlot) -> Self { Self { market, slot } }
}

#[derive(Debug)]
pub struct MarketDefinition {
    name: String,
    symbols: Vec<String>,
    slots: HashMap<String, InstrumentSlot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarketError {
    EmptyName,
    DuplicateMarket(String),
    DuplicateInstrument { market: String, symbol: String },
    TooManyMarkets,
    TooManyInstruments,
    UnknownInstrument,
    OutOfOrder,
}

impl std::fmt::Display for MarketError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}

impl std::error::Error for MarketError {}

impl MarketDefinition {
    pub fn new(name: impl Into<String>, symbols: Vec<String>) -> Result<Self, MarketError> {
        let name = name.into();
        if name.is_empty() || symbols.iter().any(String::is_empty) { return Err(MarketError::EmptyName); }
        let mut slots = HashMap::with_capacity(symbols.len());
        for (index, symbol) in symbols.iter().enumerate() {
            let slot = InstrumentSlot::try_from(index).map_err(|_| MarketError::TooManyInstruments)?;
            if slots.insert(symbol.clone(), slot).is_some() {
                return Err(MarketError::DuplicateInstrument { market: name, symbol: symbol.clone() });
            }
        }
        Ok(Self { name, symbols, slots })
    }

    pub fn name(&self) -> &str { &self.name }
    pub fn symbols(&self) -> &[String] { &self.symbols }
    pub fn len(&self) -> usize { self.symbols.len() }
    pub fn is_empty(&self) -> bool { self.symbols.is_empty() }
    pub fn slot(&self, symbol: &str) -> Option<InstrumentSlot> { self.slots.get(symbol).copied() }
}

/// Immutable configuration, shared by the producer and every consumer built
/// from this registry. Symbol resolution belongs to setup, outside replay.
#[derive(Debug)]
pub struct MarketRegistry {
    markets: Vec<Arc<MarketDefinition>>,
}

impl MarketRegistry {
    pub fn new(markets: Vec<MarketDefinition>) -> Result<Self, MarketError> {
        let mut names = HashSet::with_capacity(markets.len());
        for (index, market) in markets.iter().enumerate() {
            MarketId::try_from(index).map_err(|_| MarketError::TooManyMarkets)?;
            if !names.insert(market.name()) {
                return Err(MarketError::DuplicateMarket(market.name().to_owned()));
            }
        }
        Ok(Self { markets: markets.into_iter().map(Arc::new).collect() })
    }

    pub fn markets(&self) -> &[Arc<MarketDefinition>] { &self.markets }
    pub fn market_id(&self, name: &str) -> Option<MarketId> {
        self.markets.iter().position(|market| market.name() == name).map(|index| index as MarketId)
    }
    pub fn instrument(&self, market: MarketId, symbol: &str) -> Option<InstrumentId> {
        Some(InstrumentId::new(market, self.markets.get(market as usize)?.slot(symbol)?))
    }
}

/// Each column is independently contiguous. The validity column also allows
/// legitimate zero or negative nanosecond timestamps.
#[derive(Debug, PartialEq)]
pub struct BarColumns {
    timestamp_ns: Box<[i64]>,
    valid: Box<[bool]>,
    open: Box<[f64]>,
    high: Box<[f64]>,
    low: Box<[f64]>,
    close: Box<[f64]>,
    volume: Box<[f64]>,
}

impl BarColumns {
    fn new(len: usize) -> Self {
        Self {
            timestamp_ns: vec![0; len].into_boxed_slice(), valid: vec![false; len].into_boxed_slice(),
            open: vec![0.0; len].into_boxed_slice(), high: vec![0.0; len].into_boxed_slice(),
            low: vec![0.0; len].into_boxed_slice(), close: vec![0.0; len].into_boxed_slice(),
            volume: vec![0.0; len].into_boxed_slice(),
        }
    }

    pub fn timestamps_ns(&self) -> &[i64] { &self.timestamp_ns }
    pub fn validity(&self) -> &[bool] { &self.valid }
    pub fn opens(&self) -> &[f64] { &self.open }
    pub fn highs(&self) -> &[f64] { &self.high }
    pub fn lows(&self) -> &[f64] { &self.low }
    pub fn closes(&self) -> &[f64] { &self.close }
    pub fn volumes(&self) -> &[f64] { &self.volume }

    #[inline]
    pub fn is_valid(&self, slot: InstrumentSlot) -> bool {
        self.valid.get(slot as usize).copied().unwrap_or(false)
    }

    #[inline]
    pub fn bar(&self, slot: InstrumentSlot) -> Option<Bar> {
        if !self.is_valid(slot) { return None; }
        let index = slot as usize;
        Some(Bar {
            timestamp_ns: self.timestamp_ns[index], open: self.open[index], high: self.high[index],
            low: self.low[index], close: self.close[index], volume: self.volume[index],
        })
    }

    #[inline]
    pub fn close(&self, slot: InstrumentSlot) -> Option<f64> {
        self.is_valid(slot).then(|| self.close[slot as usize])
    }

    #[inline(always)]
    fn update(&mut self, index: usize, bar: Bar) {
        assert!(index < self.valid.len());
        // SAFETY: all columns are allocated at the same length in new(), are
        // private, and never resized. The single bounds check covers each.
        unsafe {
            *self.timestamp_ns.get_unchecked_mut(index) = bar.timestamp_ns;
            *self.valid.get_unchecked_mut(index) = true;
            *self.open.get_unchecked_mut(index) = bar.open;
            *self.high.get_unchecked_mut(index) = bar.high;
            *self.low.get_unchecked_mut(index) = bar.low;
            *self.close.get_unchecked_mut(index) = bar.close;
            *self.volume.get_unchecked_mut(index) = bar.volume;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Trade {
    pub timestamp_ns: i64,
    pub price: f64,
    pub quantity: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Quote {
    pub timestamp_ns: i64,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

/// Trades and quotes have independent timestamps and validity. Sparse quote
/// updates therefore leave the latest bar and trade unchanged.
#[derive(Debug)]
pub struct TradeColumns {
    timestamp_ns: Box<[i64]>,
    valid: Box<[bool]>,
    price: Box<[f64]>,
    quantity: Box<[f64]>,
}

impl TradeColumns {
    fn new(len: usize) -> Self {
        Self { timestamp_ns: vec![0; len].into_boxed_slice(), valid: vec![false; len].into_boxed_slice(),
               price: vec![0.0; len].into_boxed_slice(), quantity: vec![0.0; len].into_boxed_slice() }
    }
    pub fn timestamps_ns(&self) -> &[i64] { &self.timestamp_ns }
    pub fn validity(&self) -> &[bool] { &self.valid }
    pub fn prices(&self) -> &[f64] { &self.price }
    pub fn quantities(&self) -> &[f64] { &self.quantity }
    pub fn trade(&self, slot: InstrumentSlot) -> Option<Trade> {
        let index = slot as usize;
        if !*self.valid.get(index)? { return None; }
        Some(Trade { timestamp_ns: self.timestamp_ns[index], price: self.price[index], quantity: self.quantity[index] })
    }
    fn update(&mut self, slot: InstrumentSlot, trade: Trade) -> Result<(), MarketError> {
        let index = slot as usize;
        validate_update(&self.valid, &self.timestamp_ns, index, trade.timestamp_ns)?;
        self.timestamp_ns[index] = trade.timestamp_ns;
        self.valid[index] = true;
        self.price[index] = trade.price;
        self.quantity[index] = trade.quantity;
        Ok(())
    }
}

#[derive(Debug)]
pub struct QuoteColumns {
    timestamp_ns: Box<[i64]>,
    valid: Box<[bool]>,
    bid: Box<[f64]>,
    ask: Box<[f64]>,
    bid_size: Box<[f64]>,
    ask_size: Box<[f64]>,
}

impl QuoteColumns {
    fn new(len: usize) -> Self {
        Self {
            timestamp_ns: vec![0; len].into_boxed_slice(), valid: vec![false; len].into_boxed_slice(),
            bid: vec![0.0; len].into_boxed_slice(), ask: vec![0.0; len].into_boxed_slice(),
            bid_size: vec![0.0; len].into_boxed_slice(), ask_size: vec![0.0; len].into_boxed_slice(),
        }
    }
    pub fn timestamps_ns(&self) -> &[i64] { &self.timestamp_ns }
    pub fn validity(&self) -> &[bool] { &self.valid }
    pub fn bids(&self) -> &[f64] { &self.bid }
    pub fn asks(&self) -> &[f64] { &self.ask }
    pub fn bid_sizes(&self) -> &[f64] { &self.bid_size }
    pub fn ask_sizes(&self) -> &[f64] { &self.ask_size }
    pub fn quote(&self, slot: InstrumentSlot) -> Option<Quote> {
        let index = slot as usize;
        if !*self.valid.get(index)? { return None; }
        Some(Quote { timestamp_ns: self.timestamp_ns[index], bid: self.bid[index], ask: self.ask[index],
                     bid_size: self.bid_size[index], ask_size: self.ask_size[index] })
    }
    fn update(&mut self, slot: InstrumentSlot, quote: Quote) -> Result<(), MarketError> {
        let index = slot as usize;
        validate_update(&self.valid, &self.timestamp_ns, index, quote.timestamp_ns)?;
        self.timestamp_ns[index] = quote.timestamp_ns;
        self.valid[index] = true;
        self.bid[index] = quote.bid;
        self.ask[index] = quote.ask;
        self.bid_size[index] = quote.bid_size;
        self.ask_size[index] = quote.ask_size;
        Ok(())
    }
}

fn validate_update(valid: &[bool], timestamps: &[i64], index: usize, timestamp: i64) -> Result<(), MarketError> {
    if *valid.get(index).ok_or(MarketError::UnknownInstrument)? && timestamp < timestamps[index] {
        return Err(MarketError::OutOfOrder);
    }
    Ok(())
}

/// Consumer-owned state for one exchange. Configuration is immutable, and
/// indicator buffers retain their allocation when ownership is transferred
/// between the FIFO and this market.
pub struct MarketState {
    definition: Arc<MarketDefinition>,
    bars: BarColumns,
    trades: TradeColumns,
    quotes: QuoteColumns,
    opening_price: Box<[f64]>,
    opening_timestamp: Box<[i64]>,
    opening_valid: Box<[bool]>,
    pub(crate) latest: Vec<Vec<IndicatorValue>>,
    pub(crate) active: Vec<usize>,
}

impl MarketState {
    pub fn new(definition: Arc<MarketDefinition>, indicator_count: usize) -> Self {
        let len = definition.len();
        Self {
            definition,
            bars: BarColumns::new(len), trades: TradeColumns::new(len), quotes: QuoteColumns::new(len),
            opening_price: vec![0.0; len].into_boxed_slice(),
            opening_timestamp: vec![0; len].into_boxed_slice(),
            opening_valid: vec![false; len].into_boxed_slice(),
            latest: (0..len).map(|_| vec![IndicatorValue::Unavailable; indicator_count]).collect(),
            active: vec![usize::MAX; len],
        }
    }
    pub fn definition(&self) -> &MarketDefinition { &self.definition }
    #[inline]
    pub fn len(&self) -> usize { self.bars.valid.len() }
    pub fn is_empty(&self) -> bool { self.definition.is_empty() }
    pub fn bars(&self) -> &BarColumns { &self.bars }
    pub fn trades(&self) -> &TradeColumns { &self.trades }
    pub fn quotes(&self) -> &QuoteColumns { &self.quotes }
    pub fn opening_price(&self, slot: InstrumentSlot) -> Option<(i64, f64)> {
        let index = slot as usize;
        self.opening_valid.get(index)?.then(|| (self.opening_timestamp[index], self.opening_price[index]))
    }
    pub(crate) fn install_open(&mut self, slot: InstrumentSlot, timestamp_ns: i64, price: f64) {
        let index = slot as usize;
        self.opening_timestamp[index] = timestamp_ns;
        self.opening_price[index] = price;
        self.opening_valid[index] = true;
    }
    pub fn update_trade(&mut self, slot: InstrumentSlot, trade: Trade) -> Result<(), MarketError> { self.trades.update(slot, trade) }
    pub fn update_quote(&mut self, slot: InstrumentSlot, quote: Quote) -> Result<(), MarketError> { self.quotes.update(slot, quote) }
    pub(crate) fn clear_quote(&mut self, slot: InstrumentSlot) { self.quotes.valid[slot as usize] = false; }
    pub(crate) fn has_indicator_data(&self, slot: InstrumentSlot) -> bool {
        self.bars.is_valid(slot) || self.trades.valid.get(slot as usize).copied().unwrap_or(false)
    }

    // The central engine verifies all instrument IDs and chronology before
    // installing a complete timestamp, so this is the hot validated path.
    #[inline(always)]
    pub(crate) fn install_bar(&mut self, slot: InstrumentSlot, bar: Bar) { self.bars.update(slot as usize, bar); }

    pub(crate) fn snapshot_bytes(&self) -> usize {
        self.latest.capacity() * std::mem::size_of::<Vec<IndicatorValue>>()
            + self.latest.iter().map(|values| values.capacity() * std::mem::size_of::<IndicatorValue>()).sum::<usize>()
            + self.active.capacity() * std::mem::size_of::<usize>()
    }

    /// Column payloads, excluding immutable symbol metadata and indicators.
    pub fn market_data_bytes(&self) -> usize {
        self.len() * (16 * std::mem::size_of::<u64>() + 4 * std::mem::size_of::<bool>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_and_independent_streams_preserve_sparse_state() {
        let registry = MarketRegistry::new(vec![
            MarketDefinition::new("Binance", vec!["BTC".into(), "ETH".into()]).unwrap(),
            MarketDefinition::new("NSE", vec!["BTC".into()]).unwrap(),
        ]).unwrap();
        assert_eq!(registry.instrument(registry.market_id("NSE").unwrap(), "BTC"), Some(InstrumentId::new(1, 0)));
        let mut binance = MarketState::new(registry.markets()[0].clone(), 1);
        let bar = Bar { timestamp_ns: -1, open: 10.0, high: 11.0, low: 9.0, close: 10.0, volume: 5.0 };
        binance.install_bar(0, bar);
        let trade = Trade { timestamp_ns: 1, price: 12.0, quantity: 1.0 };
        binance.update_trade(0, trade).unwrap();
        let quote = Quote { timestamp_ns: 2, bid: 11.0, ask: 13.0, bid_size: 2.0, ask_size: 3.0 };
        binance.update_quote(0, quote).unwrap();
        assert_eq!(binance.bars().bar(0), Some(bar));
        assert_eq!(binance.trades().trade(0), Some(trade));
        assert_eq!(binance.quotes().quote(0), Some(quote));
        assert_eq!(binance.bars().closes(), &[10.0, 0.0]);
        assert_eq!(binance.bars().validity(), &[true, false]);
        assert_eq!(binance.trades().trade(1), None);
        assert_eq!(binance.update_trade(0, Trade { timestamp_ns: 0, ..trade }), Err(MarketError::OutOfOrder));
        assert_eq!(binance.update_quote(5, quote), Err(MarketError::UnknownInstrument));
        assert_eq!(binance.trades().trade(0), Some(trade));
    }
}
