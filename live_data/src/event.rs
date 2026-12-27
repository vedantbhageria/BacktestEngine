//! The one message every part of live data exchanges.

use backtest_engine::history::Bar;
use backtest_engine::market::{InstrumentId, Trade};
use backtest_engine::order::Side;

/// Prices and quantities are whole numbers of 1/100,000,000, as in the candle
/// files. A recording therefore keeps exactly what the exchange sent.
pub const SCALE: i64 = 100_000_000;

/// Size of one event in a log file. A socket could carry the same bytes.
pub(crate) const BYTES: usize = 80;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveEvent {
    /// Set by the hub. A jump in the numbers means events were lost.
    pub sequence: u64,
    pub instrument: InstrumentId,
    /// Start of the candle or gap. Otherwise the same as `time_ns`.
    pub start_ns: i64,
    pub time_ns: i64,
    /// More events of the same moment follow. Set by the hub.
    pub more: bool,
    pub body: Body,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body {
    /// The first price of a new candle, sent when the candle starts.
    Open { price: i64 },
    /// A completed candle.
    Candle { open: i64, high: i64, low: i64, close: i64, volume: u64 },
    Trade { price: i64, quantity: u64, aggressor: Option<Side> },
    /// The feed lost its connection from `start_ns` to `time_ns`.
    Gap,
}

impl LiveEvent {
    fn new(instrument: InstrumentId, start_ns: i64, time_ns: i64, body: Body) -> Self {
        Self { sequence: 0, instrument, start_ns, time_ns, more: false, body }
    }

    pub fn open(instrument: InstrumentId, time_ns: i64, price: i64) -> Self {
        Self::new(instrument, time_ns, time_ns, Body::Open { price })
    }
    /// `prices` are open, high, low and close.
    pub fn candle(instrument: InstrumentId, start_ns: i64, end_ns: i64, prices: [i64; 4], volume: u64) -> Self {
        let [open, high, low, close] = prices;
        Self::new(instrument, start_ns, end_ns, Body::Candle { open, high, low, close, volume })
    }
    pub fn trade(instrument: InstrumentId, time_ns: i64, price: i64, quantity: u64, aggressor: Option<Side>) -> Self {
        Self::new(instrument, time_ns, time_ns, Body::Trade { price, quantity, aggressor })
    }
    pub fn gap(instrument: InstrumentId, start_ns: i64, end_ns: i64) -> Self {
        Self::new(instrument, start_ns, end_ns, Body::Gap)
    }

    pub(crate) fn encode(&self) -> [u8; BYTES] {
        let (kind, aggressor, prices, amount) = match self.body {
            Body::Open { price } => (1, 0, [price, 0, 0, 0], 0),
            Body::Candle { open, high, low, close, volume } => (2, 0, [open, high, low, close], volume),
            Body::Trade { price, quantity, aggressor } => {
                (3, match aggressor { None => 0, Some(Side::Buy) => 1, Some(Side::Sell) => 2 }, [price, 0, 0, 0], quantity)
            }
            Body::Gap => (4, 0, [0; 4], 0),
        };
        let mut bytes = [0; BYTES];
        bytes[0] = kind;
        bytes[1] = aggressor;
        bytes[2] = self.more.into();
        bytes[4..8].copy_from_slice(&self.instrument.market.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.instrument.slot.to_le_bytes());
        // 12..16 holds the checksum.
        bytes[16..24].copy_from_slice(&self.sequence.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.start_ns.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.time_ns.to_le_bytes());
        for (index, price) in prices.into_iter().enumerate() {
            bytes[40 + index * 8..48 + index * 8].copy_from_slice(&price.to_le_bytes());
        }
        bytes[72..80].copy_from_slice(&amount.to_le_bytes());
        let sum = checksum(&bytes);
        bytes[12..16].copy_from_slice(&sum.to_le_bytes());
        bytes
    }

    /// `None` when the bytes are damaged.
    pub(crate) fn decode(bytes: &[u8; BYTES]) -> Option<Self> {
        let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let i64_at = |at: usize| u64_at(at) as i64;
        if u32_at(12) != checksum(bytes) { return None; }
        let body = match bytes[0] {
            1 => Body::Open { price: i64_at(40) },
            2 => Body::Candle { open: i64_at(40), high: i64_at(48), low: i64_at(56), close: i64_at(64), volume: u64_at(72) },
            3 => Body::Trade { price: i64_at(40), quantity: u64_at(72),
                aggressor: match bytes[1] { 0 => None, 1 => Some(Side::Buy), 2 => Some(Side::Sell), _ => return None } },
            4 => Body::Gap,
            _ => return None,
        };
        Some(Self { sequence: u64_at(16), instrument: InstrumentId::new(u32_at(4), u32_at(8)),
                    start_ns: i64_at(24), time_ns: i64_at(32), more: bytes[2] != 0, body })
    }
}

/// FNV-1a over everything except the checksum itself.
fn checksum(bytes: &[u8; BYTES]) -> u32 {
    bytes[..12].iter().chain(&bytes[16..]).fold(0x811c_9dc5, |sum, &byte| (sum ^ u32::from(byte)).wrapping_mul(0x0100_0193))
}

/// The same division as the Parquet readers, so live and replayed values match.
pub(crate) fn decimal(value: i64) -> f64 { value as f64 / SCALE as f64 }
fn amount(value: u64) -> f64 { value as f64 / SCALE as f64 }

pub(crate) fn bar(time_ns: i64, prices: [i64; 4], volume: u64) -> Bar {
    let [open, high, low, close] = prices.map(decimal);
    Bar { timestamp_ns: time_ns, open, high, low, close, volume: amount(volume) }
}
pub(crate) fn trade(time_ns: i64, price: i64, quantity: u64) -> Trade {
    Trade { timestamp_ns: time_ns, price: decimal(price), quantity: amount(quantity) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_survive_encoding_and_any_damaged_byte_is_noticed() {
        let id = InstrumentId::new(3, 70_000);
        let events = [
            LiveEvent::open(id, -5, i64::MAX), LiveEvent::candle(id, 60, 120, [4, 9, -2, 7], u64::MAX),
            LiveEvent::trade(id, i64::MAX, 1, 2, Some(Side::Sell)), LiveEvent::trade(id, 1, 1, 2, Some(Side::Buy)),
            LiveEvent::trade(id, 1, 1, 2, None), LiveEvent::gap(id, 5, 9),
        ];
        for (index, mut event) in events.into_iter().enumerate() {
            event.sequence = u64::MAX - index as u64;
            event.more = index % 2 == 0;
            let bytes = event.encode();
            assert_eq!(LiveEvent::decode(&bytes), Some(event));
            for at in 0..BYTES {
                let mut damaged = bytes;
                damaged[at] ^= 0x10;
                assert_eq!(LiveEvent::decode(&damaged), None, "byte {at}");
            }
        }
        // A power cut can leave zeros at the end of a file.
        assert_eq!(LiveEvent::decode(&[0; BYTES]), None);
    }
}
