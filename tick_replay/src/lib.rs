//! Replay stored trades, from `market_data` or benchmarks/timestamp_row_groups.py.
//! Pass Ticks::open directly to publish on the indicator thread. Market zero
//! must register the instruments in the same order as the input.
//! Without explicit price_scale and qty_scale, the BTC defaults are 100 and 10^8.

use anyhow::{Context, Result, ensure};
use backtest_engine::event_engine::{IndicatorProducer, SnapshotBlockProducer};
use backtest_engine::market::{InstrumentId, Trade};
use market_data::ticks::Reader;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::vec::IntoIter;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tick {
    pub instrument: InstrumentId,
    pub trade: Trade,
}

struct Cursor {
    pending: Receiver<Result<Vec<Trade>>>,
    batch: IntoIter<Trade>,
}

impl Cursor {
    fn advance(&mut self, slot: usize, requests: &SyncSender<usize>) -> Result<Option<i64>> {
        if self.batch.len() == 0 {
            let next = self.pending.recv().context("Parquet worker stopped")??;
            if next.is_empty() { return Ok(None) }
            self.batch = next.into_iter();
            requests.send(slot).context("Parquet worker stopped")?;
        }
        Ok(Some(self.batch.as_slice()[0].timestamp_ns))
    }
}

/// Input order defines slots in market zero. Ties use slot order, then file order.
/// One shared decoder reads at most one batch ahead per instrument.
pub struct Ticks {
    requests: SyncSender<usize>,
    cursors: Vec<Cursor>,
    heads: BinaryHeap<Reverse<(i64, usize)>>,
}

impl Ticks {
    /// Select [start, end) in Unix microseconds. Each instrument has one or more
    /// files, in order of time. The trades in them are sorted by time too.
    pub fn open(instruments: &[Vec<PathBuf>], range: Range<i64>, batch_rows: usize) -> Result<Self> {
        ensure!(!instruments.is_empty() && instruments.len() <= u32::MAX as usize, "Invalid instrument count");
        ensure!(range.start <= range.end && batch_rows > 0, "Invalid range or batch size");
        let (requests, work) = mpsc::sync_channel::<usize>(instruments.len());
        let mut sources = Vec::new();
        let mut cursors = Vec::new();
        for (slot, files) in instruments.iter().enumerate() {
            let reader = Reader::open(files, range.clone(), batch_rows)?;
            let (reply, pending) = mpsc::sync_channel(1);
            sources.push((reader, reply));
            cursors.push(Cursor { pending, batch: Vec::new().into_iter() });
            requests.send(slot)?;
        }
        // Only consuming a reply schedules another read. Dropping the iterator
        // disconnects all replies, including when execution stops on an error.
        std::thread::Builder::new().name("tick-prefetch".into()).spawn(move || {
            for slot in work {
                let (reader, reply) = &mut sources[slot];
                let batch = reader.next_batch().with_context(|| format!("Reading instrument {slot}"));
                if reply.send(batch).is_err() { break }
            }
        })?;
        let mut heads = BinaryHeap::new();
        for (slot, cursor) in cursors.iter_mut().enumerate() {
            if let Some(time) = cursor.advance(slot, &requests)? {
                heads.push(Reverse((time, slot)));
            }
        }
        Ok(Self { requests, cursors, heads })
    }
}

impl Iterator for Ticks {
    type Item = Result<Tick>;
    fn next(&mut self) -> Option<Self::Item> {
        let mut head = self.heads.peek_mut()?;
        let Reverse((_, slot)) = *head;
        let cursor = &mut self.cursors[slot];
        let trade = cursor.batch.next().expect("Heap head has a trade");
        match cursor.advance(slot, &self.requests) {
            Ok(Some(time)) => *head = Reverse((time, slot)),
            Ok(None) => { std::collections::binary_heap::PeekMut::pop(head); }
            Err(error) => {
                drop(head);
                self.heads.clear();
                return Some(Err(error));
            }
        }
        Some(Ok(Tick { instrument: InstrumentId::new(0, slot as u32), trade }))
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub events: usize,
    pub timestamps: usize,
}

/// Publish whole timestamp groups into the engine's existing bounded FIFO.
/// Use the same width limit used to allocate the channel. Discard failed runs.
pub fn publish(
    mut ticks: impl Iterator<Item = Result<Tick>>,
    width: usize,
    producer: &mut IndicatorProducer,
    tx: &mut SnapshotBlockProducer,
) -> Result<Counts> {
    let mut next = ticks.next().transpose()?;
    let mut counts = Counts::default();
    let mut events = Vec::new();
    while next.is_some() {
        let mut failure = None;
        let result = tx.publish(|block| {
            while let Some(first) = next {
                let time = first.trade.timestamp_ns;
                events.clear();
                while let Some(tick) = next.filter(|t| t.trade.timestamp_ns == time) {
                    if events.len() == width {
                        return Err(backtest_engine::event_engine::EventError::BatchCapacity);
                    }
                    events.push((tick.instrument, tick.trade, true, None));
                    next = match ticks.next().transpose() {
                        Ok(item) => item,
                        Err(error) => {
                            failure = Some(error);
                            return Ok(());
                        }
                    };
                }
                block.append(|batch| producer.fill_trades(batch, time, events.iter().copied()))?;
                counts.events += events.len();
                counts.timestamps += 1;
                if block.is_full() { break }
            }
            Ok(())
        });
        if let Some(error) = failure { return Err(error) }
        result.map_err(|e| anyhow::anyhow!("Tick publication failed: {e:?}"))?;
    }
    Ok(counts)
}
