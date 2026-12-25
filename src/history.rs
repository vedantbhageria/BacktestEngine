//! Contiguous, bounded indicator history without shifting existing observations.

use std::num::NonZeroUsize;

/// A fixed-capacity mirrored ring. Every value occupies its logical slot and a
/// mirrored slot, so a chronological window remains a single contiguous slice
/// even when it crosses the end of the underlying circular storage.
#[derive(Debug, Clone)]
pub struct RingBuffer<T> {
    storage: Vec<T>,
    capacity: usize,
    next: usize,
    len: usize,
}

impl<T: Copy + Default> RingBuffer<T> {
    pub fn new(capacity: NonZeroUsize) -> Self {
        let capacity = capacity.get();
        let physical_len = capacity.checked_mul(2).expect("Mirrored ring capacity overflow");
        Self { storage: vec![T::default(); physical_len], capacity, next: 0, len: 0 }
    }

    #[inline]
    pub fn capacity(&self) -> usize { self.capacity }

    #[inline]
    pub fn len(&self) -> usize { self.len }

    #[inline]
    pub fn is_empty(&self) -> bool { self.len == 0 }

    /// Append one observation. When full, return the evicted oldest observation.
    #[inline]
    pub fn push(&mut self, value: T) -> Option<T> {
        let evicted = if self.len == self.capacity {
            Some(self.storage[self.next])
        } else {
            self.len += 1;
            None
        };
        self.storage[self.next] = value;
        self.storage[self.next + self.capacity] = value;
        self.next += 1;
        if self.next == self.capacity { self.next = 0; }
        evicted
    }

    /// All observations currently retained, ordered oldest to newest.
    #[inline]
    pub fn as_slice(&self) -> &[T] {
        let start = if self.len == self.capacity { self.next } else { 0 };
        &self.storage[start..start + self.len]
    }

    /// The most recent `count` observations, or `None` during warm-up.
    #[inline]
    pub fn window(&self, count: NonZeroUsize) -> Option<&[T]> {
        let start = self.len.checked_sub(count.get())?;
        Some(&self.as_slice()[start..])
    }

    #[inline]
    pub fn latest(&self) -> Option<T> { self.as_slice().last().copied() }
}

/// A closed bar in the indicator engine's native numerical representation.
/// Source prices and quantities may remain fixed-point integers in market data;
/// convert them to these calculation units when delivering an event.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bar {
    pub timestamp_ns: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// Columns declared by indicator inputs or shared historical lookbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HistoryColumns(u8);

impl HistoryColumns {
    pub const NONE: Self = Self(0);
    pub const TIMESTAMP: Self = Self(1 << 0);
    pub const OPEN: Self = Self(1 << 1);
    pub const HIGH: Self = Self(1 << 2);
    pub const LOW: Self = Self(1 << 3);
    pub const CLOSE: Self = Self(1 << 4);
    pub const VOLUME: Self = Self(1 << 5);
    pub const ALL: Self = Self(0b11_1111);

    pub const fn union(self, other: Self) -> Self { Self(self.0 | other.0) }
    pub const fn contains(self, other: Self) -> bool { self.0 & other.0 == other.0 }
    pub const fn count(self) -> u32 { self.0.count_ones() }

    /// OHLCV field names for building a market-data column projection at load
    /// time. Timestamp encoding and block metadata are handled by the data source.
    pub fn market_value_columns(self) -> impl Iterator<Item = &'static str> {
        [(Self::OPEN, "open"), (Self::HIGH, "high"), (Self::LOW, "low"),
         (Self::CLOSE, "close"), (Self::VOLUME, "volume")]
            .into_iter().filter_map(move |(column, name)| self.contains(column).then_some(name))
    }
}

impl std::ops::BitOr for HistoryColumns {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self { self.union(rhs) }
}

/// Instrument-local OHLCV history in structure-of-arrays form. The field slices
/// share the same chronological row positions, enabling window-based indicators
/// to operate directly on contiguous data.
#[derive(Debug, Clone)]
pub struct BarHistory {
    timestamps: Option<Box<[i64]>>,
    open: Option<Box<[f64]>>,
    high: Option<Box<[f64]>>,
    low: Option<Box<[f64]>>,
    close: Option<Box<[f64]>>,
    volume: Option<Box<[f64]>>,
    columns: HistoryColumns,
    capacity: usize,
    next: usize,
    len: usize,
}

impl BarHistory {
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self::with_columns(capacity, HistoryColumns::ALL)
    }

    /// Allocate only the requested columns. The set remains fixed for the
    /// history's lifetime, keeping per-observation allocation unnecessary.
    pub fn with_columns(capacity: NonZeroUsize, columns: HistoryColumns) -> Self {
        let capacity = capacity.get();
        let physical_len = capacity.checked_mul(2).expect("Mirrored ring capacity overflow");
        let allocate = |column| columns.contains(column).then(|| vec![0.0; physical_len].into_boxed_slice());
        Self {
            timestamps: columns.contains(HistoryColumns::TIMESTAMP).then(|| vec![0; physical_len].into_boxed_slice()),
            open: allocate(HistoryColumns::OPEN),
            high: allocate(HistoryColumns::HIGH),
            low: allocate(HistoryColumns::LOW),
            close: allocate(HistoryColumns::CLOSE),
            volume: allocate(HistoryColumns::VOLUME),
            columns,
            capacity,
            next: 0,
            len: 0,
        }
    }

    #[inline]
    pub fn push(&mut self, bar: Bar) {
        debug_assert!(self.timestamps().last().is_none_or(|&timestamp| timestamp <= bar.timestamp_ns));
        let primary = self.next;
        let mirror = primary + self.capacity;
        // All six columns advance together. One cursor maintains alignment and
        // eliminates repeated wraparound calculations for individual columns.
        if let Some(column) = &mut self.timestamps { column[primary] = bar.timestamp_ns; column[mirror] = bar.timestamp_ns; }
        if let Some(column) = &mut self.open { column[primary] = bar.open; column[mirror] = bar.open; }
        if let Some(column) = &mut self.high { column[primary] = bar.high; column[mirror] = bar.high; }
        if let Some(column) = &mut self.low { column[primary] = bar.low; column[mirror] = bar.low; }
        if let Some(column) = &mut self.close { column[primary] = bar.close; column[mirror] = bar.close; }
        if let Some(column) = &mut self.volume { column[primary] = bar.volume; column[mirror] = bar.volume; }
        self.len = (self.len + 1).min(self.capacity);
        self.next += 1;
        if self.next == self.capacity { self.next = 0; }
    }

    #[inline]
    fn ordered<'a, T>(&self, storage: Option<&'a [T]>) -> &'a [T] {
        let start = if self.len == self.capacity { self.next } else { 0 };
        storage.map_or(&[], |values| &values[start..start + self.len])
    }

    #[inline]
    pub fn columns(&self) -> HistoryColumns { self.columns }

    /// Raw value-buffer bytes, excluding the small shared history descriptor.
    pub fn allocated_value_bytes(&self) -> usize { self.capacity * 2 * 8 * self.columns.count() as usize }

    #[inline]
    pub fn len(&self) -> usize { self.len }

    #[inline]
    pub fn is_empty(&self) -> bool { self.len == 0 }

    #[inline]
    pub fn capacity(&self) -> usize { self.capacity }

    /// The bar `ago` observations before the newest, where 0 is the newest.
    /// `None` when it is not retained or some column was not stored.
    pub fn bar(&self, ago: usize) -> Option<Bar> {
        let row = self.len.checked_sub(ago)?.checked_sub(1)?;
        Some(Bar {
            timestamp_ns: *self.timestamps().get(row)?, open: *self.open().get(row)?, high: *self.high().get(row)?,
            low: *self.low().get(row)?, close: *self.close().get(row)?, volume: *self.volume().get(row)?,
        })
    }

    #[inline]
    pub fn timestamps(&self) -> &[i64] { self.ordered(self.timestamps.as_deref()) }

    #[inline]
    pub fn open(&self) -> &[f64] { self.ordered(self.open.as_deref()) }

    #[inline]
    pub fn high(&self) -> &[f64] { self.ordered(self.high.as_deref()) }

    #[inline]
    pub fn low(&self) -> &[f64] { self.ordered(self.low.as_deref()) }

    #[inline]
    pub fn close(&self) -> &[f64] { self.ordered(self.close.as_deref()) }

    #[inline]
    pub fn volume(&self) -> &[f64] { self.ordered(self.volume.as_deref()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mirrored_window_preserves_order_after_multiple_wraps() {
        let mut ring = RingBuffer::new(NonZeroUsize::new(3).unwrap());
        assert!(ring.is_empty());
        assert!(ring.window(NonZeroUsize::new(2).unwrap()).is_none());
        for value in 1..=3 { assert_eq!(ring.push(value), None); }
        assert_eq!(ring.as_slice(), &[1, 2, 3]);
        for value in 4..=11 {
            assert_eq!(ring.push(value), Some(value - 3));
            assert_eq!(ring.as_slice(), &[value - 2, value - 1, value]);
        }
        assert_eq!(ring.window(NonZeroUsize::new(2).unwrap()), Some(&[10, 11][..]));
        assert_eq!(ring.latest(), Some(11));
    }

    #[test]
    fn capacity_one_returns_the_previous_value() {
        let mut ring = RingBuffer::new(NonZeroUsize::new(1).unwrap());
        assert_eq!(ring.push(7), None);
        assert_eq!(ring.push(8), Some(7));
        assert_eq!(ring.as_slice(), &[8]);
    }

    #[test]
    fn bar_history_keeps_columns_aligned_over_wraparound() {
        let mut history = BarHistory::new(NonZeroUsize::new(2).unwrap());
        for price in 1..=5 {
            let x = f64::from(price);
            history.push(Bar { timestamp_ns: i64::from(price), open: x, high: x + 1.0,
                               low: x - 1.0, close: x + 0.5, volume: x * 10.0 });
        }
        assert_eq!(history.timestamps(), &[4, 5]);
        assert_eq!(history.open(), &[4.0, 5.0]);
        assert_eq!(history.high(), &[5.0, 6.0]);
        assert_eq!(history.low(), &[3.0, 4.0]);
        assert_eq!(history.close(), &[4.5, 5.5]);
        assert_eq!(history.volume(), &[40.0, 50.0]);
    }

    #[test]
    fn selected_history_stores_only_requested_columns_across_wraparound() {
        let selected = HistoryColumns::CLOSE | HistoryColumns::VOLUME;
        let mut history = BarHistory::with_columns(NonZeroUsize::new(2).unwrap(), selected);
        for i in 1..=5 {
            let price = f64::from(i);
            history.push(Bar { timestamp_ns: i64::from(i), open: price, high: price, low: price,
                               close: price, volume: price * 10.0 });
        }
        assert_eq!(history.columns(), selected);
        assert_eq!(selected.market_value_columns().collect::<Vec<_>>(), ["close", "volume"]);
        assert_eq!(history.len(), 2);
        assert_eq!(history.close(), &[4.0, 5.0]);
        assert_eq!(history.volume(), &[40.0, 50.0]);
        assert!(history.timestamps().is_empty() && history.open().is_empty() && history.high().is_empty() && history.low().is_empty());
        assert_eq!(history.allocated_value_bytes(), 64);
    }
}
