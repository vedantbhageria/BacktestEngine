use anyhow::{Context, Result, bail, ensure};
use memmap2::{Mmap, MmapOptions};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, binary_heap::PeekMut};
use std::fs::{self, File, OpenOptions};
use std::hint::black_box;
use std::io::{ErrorKind, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;
use backtest_engine::event_engine::{IndicatorProducer, SnapshotBlockProducer};
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry, Trade};
use backtest_engine::order::Side;

mod indicator_benchmark;
#[path = "../../market_state_layout.rs"]
mod market_state_layout;
#[path = "../../execution_replay.rs"]
mod execution_replay;

const SYMBOLS: usize = 100;
const DAY_NS: u64 = 86_400_000_000_000;
const BURST_NS: u64 = 100_000_000;
const GENERATOR_SEED: u64 = 0xC01D_2026_1221_0000;
const CACHE_MAGIC: &[u8; 8] = b"SCHEDIDX";
const END_OF_BUCKET: u8 = 0x80;
const INSTRUMENT_MASK: u8 = 0x7f;
const EMPTY: i64 = i64::MAX;
const METHODS: [&str; 3] = ["direct", "heap", "bucket"];
type Ticks = [Vec<i64>; SYMBOLS];

// Fixed, reproducible synthetic streams; the distribution varies by instrument.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D049BB133111EB);
        value ^ (value >> 31)
    }
}

fn generate_ticks(total: usize) -> Ticks {
    let weights: [usize; SYMBOLS] = std::array::from_fn(|rank| 1_000_000 / (rank + 5));
    let total_weight: usize = weights.iter().sum();
    let mut accumulated = 0;
    let mut assigned = 0;
    let streams = std::array::from_fn(|instrument| {
        accumulated += weights[instrument];
        let target = (total as u128 * accumulated as u128 / total_weight as u128) as usize;
        let count = target - assigned;
        assigned = target;
        let mut rng = SplitMix64(GENERATOR_SEED ^ instrument as u64);
        let mut timestamps = Vec::with_capacity(count);
        for _ in 0..count {
            let mut timestamp = rng.next() % DAY_NS;
            // Deliberately include shared bursts to exercise simultaneous-event grouping.
            if rng.next() % 10 == 0 {
                timestamp = timestamp / BURST_NS * BURST_NS;
            }
            timestamps.push(timestamp as i64);
        }
        timestamps.sort_unstable();
        timestamps
    });
    assert_eq!(assigned, total);
    streams
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ReplayResult {
    events: usize,
    buckets: usize,
    checksum: u64,
    last_timestamp: i64,
}

struct Sink {
    result: ReplayResult,
}

impl Sink {
    fn new() -> Self {
        Self { result: ReplayResult { events: 0, buckets: 0, checksum: 0xCBF29CE484222325, last_timestamp: -1 } }
    }

    #[inline(always)]
    fn emit(&mut self, timestamp: i64, instrument: usize, row: usize) {
        debug_assert!(timestamp >= self.result.last_timestamp);
        self.result.buckets += usize::from(timestamp != self.result.last_timestamp);
        self.result.last_timestamp = timestamp;
        self.result.events += 1;
        let key = timestamp as u64 ^ (instrument as u64).rotate_left(47) ^ (row as u64).rotate_left(21);
        // Order-sensitive fingerprint of the exact timestamp, instrument, and row sequence.
        self.result.checksum = self.result.checksum.rotate_left(7).wrapping_add(key).wrapping_mul(0x100000001B3);
    }
}

#[derive(Clone)]
struct DirectState {
    heads: [i64; SYMBOLS],
    positions: [usize; SYMBOLS],
}

impl DirectState {
    fn new(ticks: &Ticks) -> Self {
        Self { heads: std::array::from_fn(|i| ticks[i].first().copied().unwrap_or(EMPTY)), positions: [0; SYMBOLS] }
    }

    #[inline(always)]
    fn advance(&mut self, ticks: &Ticks, instrument: usize, timestamp: i64, sink: &mut Sink) {
        let events = &ticks[instrument];
        let position = &mut self.positions[instrument];
        while *position < events.len() && events[*position] == timestamp {
            sink.emit(timestamp, instrument, *position);
            *position += 1;
        }
        self.heads[instrument] = events.get(*position).copied().unwrap_or(EMPTY);
    }

    fn replay(&mut self, ticks: &Ticks) -> ReplayResult {
        let mut sink = Sink::new();
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("avx2") {
            // SAFETY: the VM's CPU supports AVX2; the fixed array has 100 entries,
            // and the vector loads below always operate on four in-bounds entries.
            unsafe { self.replay_avx2(ticks, &mut sink) };
            return black_box(sink.result);
        }
        loop {
            let timestamp = *self.heads.iter().min().expect("100 cursors");
            if timestamp == EMPTY { break; }
            for instrument in 0..SYMBOLS {
                if self.heads[instrument] == timestamp {
                    self.advance(ticks, instrument, timestamp, &mut sink);
                }
            }
        }
        black_box(sink.result)
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn replay_avx2(&mut self, ticks: &Ticks, sink: &mut Sink) {
        use std::arch::x86_64::*;

        loop {
            let mut minima = _mm256_set1_epi64x(EMPTY);
            for start in (0..SYMBOLS).step_by(4) {
                // SAFETY: four timestamps are in bounds, with no alignment requirement.
                let values = unsafe { _mm256_loadu_si256(self.heads.as_ptr().add(start).cast()) };
                let greater = _mm256_cmpgt_epi64(minima, values);
                minima = _mm256_blendv_epi8(minima, values, greater);
            }
            let mut lanes = [0_i64; 4];
            unsafe { _mm256_storeu_si256(lanes.as_mut_ptr().cast(), minima) };
            let timestamp = *lanes.iter().min().expect("four SIMD lanes");
            if timestamp == EMPTY { break; }
            let target = _mm256_set1_epi64x(timestamp);

            // SIMD equality identifies matching cursors without a branch for every instrument.
            for start in (0..SYMBOLS).step_by(4) {
                let values = unsafe { _mm256_loadu_si256(self.heads.as_ptr().add(start).cast()) };
                let equal = _mm256_cmpeq_epi64(values, target);
                let mut mask = _mm256_movemask_pd(_mm256_castsi256_pd(equal)) as u32;
                while mask != 0 {
                    let lane = mask.trailing_zeros() as usize;
                    self.advance(ticks, start + lane, timestamp, sink);
                    mask &= mask - 1;
                }
            }
        }
    }
}

#[derive(Clone)]
struct HeapState {
    heads: BinaryHeap<Reverse<(i64, u8)>>,
    positions: [usize; SYMBOLS],
}

impl HeapState {
    fn new(ticks: &Ticks) -> Self {
        let initial = ticks.iter().enumerate().filter_map(|(instrument, events)| {
            events.first().map(|&timestamp| Reverse((timestamp, instrument as u8)))
        }).collect::<Vec<_>>();
        Self { heads: BinaryHeap::from(initial), positions: [0; SYMBOLS] }
    }

    fn logical_bytes(&self) -> usize {
        size_of::<Self>() + self.heads.capacity() * size_of::<Reverse<(i64, u8)>>()
    }

    fn merge(&mut self, ticks: &Ticks, mut emit: impl FnMut(i64, usize, usize)) {
        while let Some(mut head) = self.heads.peek_mut() {
            let Reverse((timestamp, id)) = *head;
            let instrument = id as usize;
            let events = &ticks[instrument];
            let position = &mut self.positions[instrument];
            while *position < events.len() && events[*position] == timestamp {
                emit(timestamp, instrument, *position);
                *position += 1;
            }
            if let Some(&next) = events.get(*position) {
                // Replace the root and sift once, rather than separate pop and push operations.
                *head = Reverse((next, id));
            } else {
                PeekMut::pop(head);
            }
        }
    }

    fn replay(&mut self, ticks: &Ticks) -> ReplayResult {
        let mut sink = Sink::new();
        self.merge(ticks, |timestamp, instrument, row| sink.emit(timestamp, instrument, row));
        black_box(sink.result)
    }
}

// A single byte represents an event: seven bits identify the instrument, and the
// high bit marks the last event in its timestamp bucket. The first event's cursor
// supplies the bucket timestamp. No timestamp or row pointer is duplicated.
struct BucketIndex {
    entries: Vec<u8>,
    build_heap_bytes: usize,
}

struct BucketRecorder {
    entries: Vec<u8>,
    previous: i64,
}

impl BucketRecorder {
    fn new(total: usize) -> Self {
        assert!(SYMBOLS <= 128);
        Self { entries: Vec::with_capacity(total), previous: -1 }
    }

    #[inline(always)]
    fn record(&mut self, timestamp: i64, instrument: usize) {
        if timestamp != self.previous {
            if let Some(last) = self.entries.last_mut() { *last |= END_OF_BUCKET; }
            self.previous = timestamp;
        }
        self.entries.push(instrument as u8);
    }

    fn finish(mut self) -> Vec<u8> {
        if let Some(last) = self.entries.last_mut() { *last |= END_OF_BUCKET; }
        self.entries
    }
}

impl BucketIndex {
    fn build(ticks: &Ticks, total: usize) -> Self {
        let mut recorder = BucketRecorder::new(total);
        let mut heap = HeapState::new(ticks);
        let build_heap_bytes = heap.logical_bytes();
        heap.merge(ticks, |timestamp, instrument, _| recorder.record(timestamp, instrument));
        let entries = recorder.finish();
        assert_eq!(entries.len(), total);
        Self { entries, build_heap_bytes }
    }

    fn replay(&self, ticks: &Ticks) -> ReplayResult {
        replay_bucket_entries(&self.entries, ticks)
    }
}

fn replay_bucket_entries(entries: &[u8], ticks: &Ticks) -> ReplayResult {
    let mut positions = [0_usize; SYMBOLS];
    let mut timestamp = 0;
    let mut begin_bucket = true;
    let mut sink = Sink::new();
    for &entry in entries {
        let instrument = (entry & INSTRUMENT_MASK) as usize;
        let row = positions[instrument];
        if begin_bucket {
            timestamp = ticks[instrument][row];
        }
        sink.emit(timestamp, instrument, row);
        positions[instrument] += 1;
        begin_bucket = entry & END_OF_BUCKET != 0;
    }
    assert!(begin_bucket);
    assert!(positions.iter().zip(ticks).all(|(&position, stream)| position == stream.len()));
    black_box(sink.result)
}

struct TickStateReplay<'a> {
    entries: &'a [u8],
    ticks: &'a Ticks,
    prices: &'a [Vec<f64>],
}

impl market_state_layout::Replay for TickStateReplay<'_> {
    fn replay<L: market_state_layout::Layout>(&self, state: &mut L, workload: market_state_layout::Workload)
        -> market_state_layout::ReplayResult
    {
        use market_state_layout::{PriceField, ReplayResult, TradeState, trade_checksum};
        let mut positions = [0_usize; SYMBOLS];
        let mut bucket_start = 0;
        let mut timestamps = 0;
        let mut local_checksum = 0_u64;
        let mut scan_checksum = 0_u64;
        for (index, &entry) in self.entries.iter().enumerate() {
            let id = (entry & INSTRUMENT_MASK) as usize;
            let row = positions[id];
            state.update_trade(id, TradeState {
                timestamp_ns: self.ticks[id][row], price: self.prices[id][row],
                quantity: 0.0, // The original synthetic price stream has no size.
            }, (row + 1) as u64);
            positions[id] += 1;
            if entry & END_OF_BUCKET != 0 {
                let current = black_box(&*state);
                for &updated in &self.entries[bucket_start..=index] {
                    let instrument = (updated & INSTRUMENT_MASK) as usize;
                    let (trade, snapshot) = current.trade(instrument);
                    local_checksum = local_checksum.wrapping_add(trade_checksum(trade, snapshot).rotate_left(instrument as u32 % 64));
                }
                if workload.scan() {
                    scan_checksum = scan_checksum.wrapping_add(current.count_above(PriceField::Trade, 1500.0) as u64);
                }
                timestamps += 1;
                bucket_start = index + 1;
            }
        }
        assert_eq!(bucket_start, self.entries.len());
        assert!(positions.iter().zip(self.ticks).all(|(&row, stream)| row == stream.len()));
        ReplayResult { events: self.entries.len(), timestamps, local_checksum, scan_checksum }
    }
}

fn market_state_benchmark(directory: &Path, total: usize, report: &Path) -> Result<()> {
    let key = CacheKey::new(total);
    let ticks = generate_ticks(total);
    let prices = indicator_benchmark::generate_prices(&ticks);
    let cache = MappedSchedule::open(&key.path(directory), &key)?;
    let entries = cache.entries();
    let sequence = replay_bucket_entries(entries, &ticks);
    ensure!(sequence == cache.header.sequence, "Persisted schedule replay differs from original");
    market_state_layout::benchmark(
        &TickStateReplay { entries, ticks: &ticks, prices: &prices },
        "crypto_sparse_ticks", total, sequence.buckets, report,
    )
}

struct ExecutionTickFeed<'a> {
    ticks: &'a Ticks,
    prices: &'a [Vec<f64>],
    entries: &'a [u8],
    buckets: usize,
    max_bucket: usize,
}

impl execution_replay::Feed for ExecutionTickFeed<'_> {
    fn max_batch_events(&self) -> usize { self.max_bucket }
    fn events(&self) -> usize { self.entries.len() }
    fn timestamps(&self) -> usize { self.buckets }
    fn produce(&self, producer: &mut IndicatorProducer, tx: &mut SnapshotBlockProducer) -> Result<()> {
        execution_replay::Scheduled::drive(self, producer, tx)
    }
}

impl execution_replay::Scheduled for ExecutionTickFeed<'_> {
    fn drive(&self, producer: &mut IndicatorProducer, tx: &mut impl execution_replay::Output) -> Result<()> {
        let mut positions = [0_usize; SYMBOLS];
        let mut observations = Vec::<(InstrumentId, Trade, bool, Option<Side>)>::with_capacity(self.max_bucket);
        let mut offset = 0;
        while offset < self.entries.len() {
            tx.publish(|block| {
                for _ in 0..block.capacity() {
                    let Some(&first) = self.entries.get(offset) else { break; };
                    let first_instrument = (first & INSTRUMENT_MASK) as usize;
                    let timestamp = self.ticks[first_instrument][positions[first_instrument]];
                    observations.clear();
                    loop {
                        let entry = self.entries[offset];
                        let instrument = (entry & INSTRUMENT_MASK) as usize;
                        let row = positions[instrument];
                        observations.push((
                            InstrumentId::new(0, instrument as u32),
                            Trade { timestamp_ns: timestamp, price: self.prices[instrument][row], quantity: 0.0 },
                            false, None,
                        ));
                        positions[instrument] += 1;
                        offset += 1;
                        if entry & END_OF_BUCKET != 0 { break; }
                    }
                    block.append(|slot| producer.fill_trades(slot, timestamp, observations.iter().copied()))?;
                }
                Ok(())
            })?;
        }
        ensure!(offset == self.entries.len() && positions.iter().zip(self.ticks).all(|(&row, stream)| row == stream.len()), "Incomplete tick feed");
        Ok(())
    }
}

fn execution_benchmark(directory: &Path, total: usize, report: &Path, mode: &str) -> Result<()> {
    let key = CacheKey::new(total);
    let ticks = generate_ticks(total);
    let prices = indicator_benchmark::generate_prices(&ticks);
    let cache = MappedSchedule::open(&key.path(directory), &key)?;
    let entries = cache.entries();
    let sequence = replay_bucket_entries(entries, &ticks);
    ensure!(sequence == cache.header.sequence, "Persisted schedule replay differs from original");
    let mut width = 0;
    let mut max_bucket = 0;
    for &entry in entries {
        width += 1;
        if entry & END_OF_BUCKET != 0 {
            max_bucket = max_bucket.max(width);
            width = 0;
        }
    }
    let registry = MarketRegistry::new(vec![MarketDefinition::new("Synthetic crypto", (0..SYMBOLS).map(|id| format!("crypto_{id}")).collect())?])?;
    let feed = ExecutionTickFeed { ticks: &ticks, prices: &prices, entries, buckets: sequence.buckets, max_bucket };
    match mode {
        "portfolio" | "sandbox" => execution_replay::portfolio_benchmark(&feed, &registry, "crypto_sparse_ticks", report),
        "fifo-blocks" => execution_replay::block_benchmark(&feed, &registry, "crypto_sparse_ticks", report),
        "compare" => execution_replay::compare(&feed, &registry, "sparse_ticks", report),
        "queue-wait" => execution_replay::wait_benchmark(&feed, &registry, "crypto_sparse_ticks", report),
        _ => execution_replay::benchmark(&feed, &registry, "crypto_sparse_ticks", report),
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct CacheKey {
    format_version: u32,
    generator_version: u32,
    seed: u64,
    instruments: usize,
    events: usize,
    duration_ns: u64,
    burst_grid_ns: u64,
}

impl CacheKey {
    fn new(total: usize) -> Self {
        Self { format_version: 1, generator_version: 1, seed: GENERATOR_SEED,
               instruments: SYMBOLS, events: total, duration_ns: DAY_NS, burst_grid_ns: BURST_NS }
    }

    fn path(&self, directory: &Path) -> PathBuf {
        directory.join(format!("synthetic-v{}-{}-{}-{:016x}-{}-{}.schedule",
                               self.generator_version, self.instruments, self.events,
                               self.seed, self.duration_ns, self.burst_grid_ns))
    }
}

#[derive(Serialize, Deserialize)]
struct CacheHeader {
    key: CacheKey,
    sequence: ReplayResult,
}

struct MappedSchedule {
    mapping: Mmap,
    body_start: usize,
    header: CacheHeader,
}

impl MappedSchedule {
    fn open(path: &Path, expected: &CacheKey) -> Result<Self> {
        let file = File::open(path)?;
        // SAFETY: cache publication is atomic and this application opens completed
        // index files read-only. It never modifies an already published index.
        let mapping = unsafe { MmapOptions::new().map(&file)? };
        ensure!(mapping.len() >= 12 && &mapping[..8] == CACHE_MAGIC, "Invalid schedule cache magic");
        let length = u32::from_le_bytes(mapping[8..12].try_into()?) as usize;
        let body_start = 12_usize.checked_add(length).context("Schedule header overflow")?;
        ensure!(body_start <= mapping.len(), "Truncated schedule header");
        let header: CacheHeader = serde_json::from_slice(&mapping[12..body_start])?;
        ensure!(&header.key == expected, "Schedule cache does not match the requested dataset");
        ensure!(mapping.len() - body_start == expected.events && header.sequence.events == expected.events,
                "Invalid schedule event count");
        Ok(Self { mapping, body_start, header })
    }

    fn entries(&self) -> &[u8] { &self.mapping[self.body_start..] }
}

fn publish_cache(path: &Path, header: &CacheHeader, entries: &[u8]) -> Result<()> {
    let serialized = serde_json::to_vec(header)?;
    let length = u32::try_from(serialized.len())?;
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    let mut file = OpenOptions::new().write(true).create_new(true).open(&temporary)?;

    let result = (|| -> Result<()> {
        file.write_all(CACHE_MAGIC)?;
        file.write_all(&length.to_le_bytes())?;
        file.write_all(&serialized)?;
        file.write_all(entries)?;
        file.sync_all()?;
        // Hard-link publication is atomic on the same filesystem and cannot
        // overwrite an index published by another builder process.
        match fs::hard_link(&temporary, path) {
            Ok(()) => {},
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                let existing = MappedSchedule::open(path, &header.key)?;
                ensure!(existing.header.sequence == header.sequence, "Concurrent builder output differs");
            },
            Err(error) => return Err(error.into()),
        }
        Ok(())
    })();
    drop(file);
    let cleanup = fs::remove_file(&temporary);
    result?;
    cleanup?;
    Ok(())
}

fn cache_build(directory: &Path, total: usize) -> Result<()> {
    ensure!(total >= SYMBOLS, "Expected at least one hundred ticks");
    fs::create_dir_all(directory)?;
    let key = CacheKey::new(total);
    let path = key.path(directory);
    if path.exists() {
        let existing = MappedSchedule::open(&path, &key)?;
        println!("Existing cache: {} ({} index bytes)", path.display(), existing.entries().len());
        return Ok(());
    }
    let ticks = generate_ticks(total);
    let started = Instant::now();
    let index = BucketIndex::build(&ticks, total);
    let build_seconds = started.elapsed().as_secs_f64();
    let header = CacheHeader { key, sequence: index.replay(&ticks) };
    let started = Instant::now();
    publish_cache(&path, &header, &index.entries)?;
    let write_seconds = started.elapsed().as_secs_f64();
    println!("Published {} ({} bytes incl. header); build {:.3}ms; write+sync {:.3}ms",
             path.display(), fs::metadata(&path)?.len(), build_seconds * 1000.0, write_seconds * 1000.0);
    Ok(())
}

fn cache_replay(directory: &Path, total: usize, json_output: bool) -> Result<()> {
    let key = CacheKey::new(total);
    let path = key.path(directory);
    let ticks = generate_ticks(total);
    let started = Instant::now();
    let cache = MappedSchedule::open(&path, &key)?;
    let open_seconds = started.elapsed().as_secs_f64();
    let started = Instant::now();
    let result = replay_bucket_entries(cache.entries(), &ticks);
    let replay_seconds = started.elapsed().as_secs_f64();
    ensure!(result == cache.header.sequence, "Persisted schedule replay differs from original");
    if json_output {
        println!("{}", serde_json::json!({
            "cache_hit": true, "events": result.events, "buckets": result.buckets,
            "index_bytes": cache.entries().len(), "index_open_ms": open_seconds * 1000.0,
            "replay_ms": replay_seconds * 1000.0, "publish_ms": 0.0,
            "checksum": result.checksum.to_string(),
        }));
    } else {
        println!("Mapped {} index bytes in {:.3}ms; replayed {} events in {:.3}ms; checksum verified",
                 cache.entries().len(), open_seconds * 1000.0, result.events, replay_seconds * 1000.0);
    }
    Ok(())
}

fn replay_with_cache(directory: &Path, total: usize, json_output: bool) -> Result<()> {
    ensure!(total >= SYMBOLS, "Expected at least one hundred ticks");
    fs::create_dir_all(directory)?;
    let key = CacheKey::new(total);
    let path = key.path(directory);
    if path.exists() {
        return cache_replay(directory, total, json_output);
    }

    let ticks = generate_ticks(total);
    let mut heap = HeapState::new(&ticks);
    let mut sink = Sink::new();
    let mut recorder = BucketRecorder::new(total);
    let started = Instant::now();
    // One chronological merge. The live engine consumer and cache recorder
    // receive the same ordered event, before any strategy-specific decisions.
    heap.merge(&ticks, |timestamp, instrument, row| {
        sink.emit(timestamp, instrument, row);
        recorder.record(timestamp, instrument);
    });
    let replay_seconds = started.elapsed().as_secs_f64();
    let entries = recorder.finish();
    ensure!(entries.len() == total && sink.result.events == total, "Incomplete schedule; refusing to publish");
    let header = CacheHeader { key, sequence: sink.result };
    if !json_output {
        println!("First min-heap replay + recording: {} events, {:.3}ms, {} index bytes",
                 total, replay_seconds * 1000.0, entries.len());
    }
    let sequence = header.sequence.clone();

    // The event loop has finished its initial replay. A persistent engine can
    // keep running while this worker writes the completed, immutable schedule.
    let published_path = path.clone();
    let publishing = std::thread::spawn(move || -> Result<f64> {
        let started = Instant::now();
        publish_cache(&published_path, &header, &entries)?;
        Ok(started.elapsed().as_secs_f64())
    });
    // This command-line demonstration joins before exit to guarantee persistence.
    let published_seconds = publishing.join().map_err(|_| anyhow::anyhow!("Cache writer panicked"))??;
    if json_output {
        println!("{}", serde_json::json!({
            "cache_hit": false, "events": sequence.events, "buckets": sequence.buckets,
            "index_bytes": total, "index_open_ms": 0.0, "replay_ms": replay_seconds * 1000.0,
            "publish_ms": published_seconds * 1000.0, "checksum": sequence.checksum.to_string(),
        }));
    } else {
        println!("Background cache publication: {:.3}ms; {} bytes; {}",
                 published_seconds * 1000.0, fs::metadata(&path)?.len(), path.display());
    }
    Ok(())
}

fn clear_schedule_cache(directory: &Path, total: usize) -> Result<()> {
    let path = CacheKey::new(total).path(directory);
    let cleared = match fs::remove_file(&path) {
        Ok(()) => true,
        Err(error) if error.kind() == ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    println!("{}", serde_json::json!({"cleared": cleared}));
    Ok(())
}

enum Scheduler {
    Direct(DirectState),
    Heap(HeapState),
    Bucket(BucketIndex),
}

impl Scheduler {
    fn build(method: &str, ticks: &Ticks, total: usize) -> Result<Self> {
        Ok(match method {
            "direct" => Self::Direct(DirectState::new(ticks)),
            "heap" => Self::Heap(HeapState::new(ticks)),
            "bucket" => Self::Bucket(BucketIndex::build(ticks, total)),
            _ => bail!("Unknown scheduler: {method}"),
        })
    }

    fn memory(&self) -> (usize, usize, usize) {
        // Returned values: index bytes, runtime scheduler bytes, build working bytes.
        match self {
            Self::Direct(_) => (0, size_of::<DirectState>(), size_of::<DirectState>()),
            Self::Heap(heap) => (0, heap.logical_bytes(), heap.logical_bytes()),
            Self::Bucket(index) => {
                let index_bytes = index.entries.capacity();
                let runtime = size_of::<BucketIndex>() + index_bytes + size_of::<[usize; SYMBOLS]>();
                let build = size_of::<BucketIndex>() + index_bytes + index.build_heap_bytes;
                (index_bytes, runtime, build)
            }
        }
    }

    fn timed_replay(&self, ticks: &Ticks) -> (f64, ReplayResult) {
        // A replay uses fresh cursor state; cloning the tiny direct/heap setup is
        // excluded so index construction and replay are reported independently.
        match self {
            Self::Direct(initial) => {
                let mut state = initial.clone();
                let started = Instant::now();
                let result = state.replay(ticks);
                (started.elapsed().as_secs_f64(), result)
            }
            Self::Heap(initial) => {
                let mut state = initial.clone();
                let started = Instant::now();
                let result = state.replay(ticks);
                (started.elapsed().as_secs_f64(), result)
            }
            Self::Bucket(index) => {
                let started = Instant::now();
                let result = index.replay(ticks);
                (started.elapsed().as_secs_f64(), result)
            }
        }
    }
}

fn memory_status() -> Result<(usize, usize)> {
    let status = fs::read_to_string("/proc/self/status")?;
    let get = |key: &str| -> Result<usize> {
        let line = status.lines().find(|line| line.starts_with(key)).with_context(|| format!("Missing {key}"))?;
        Ok(line.split_whitespace().nth(1).context("Missing memory value")?.parse::<usize>()? * 1024)
    };
    Ok((get("VmRSS:")?, get("VmHWM:")?))
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

#[derive(Serialize, Deserialize)]
struct Run {
    method: String,
    ticks: usize,
    symbols: usize,
    market_timestamp_bytes: usize,
    setup_seconds: f64,
    index_bytes: usize,
    runtime_scheduler_bytes: usize,
    build_working_bytes: usize,
    rss_before_build: usize,
    rss_after_build: usize,
    peak_rss_after_build: usize,
    replay_seconds: f64,
    replay_samples: Vec<f64>,
    result: ReplayResult,
}

fn worker(method: &str, total: usize, passes: usize) -> Result<()> {
    let ticks = generate_ticks(total);
    let market_timestamp_bytes = ticks.iter().map(|stream| stream.capacity() * size_of::<i64>()).sum();
    let (rss_before_build, _) = memory_status()?;
    let started = Instant::now();
    let scheduler = Scheduler::build(method, &ticks, total)?;
    let setup_seconds = started.elapsed().as_secs_f64();
    let (index_bytes, runtime_scheduler_bytes, build_working_bytes) = scheduler.memory();
    let (rss_after_build, peak_rss_after_build) = memory_status()?;

    let mut samples = Vec::new();
    let (first_seconds, first_result) = scheduler.timed_replay(&ticks);
    ensure!(first_result.events == total, "Missing synthetic ticks");
    samples.push(first_seconds);
    for _ in 1..passes {
        let (seconds, result) = scheduler.timed_replay(&ticks);
        ensure!(first_result == result, "Replay output changed between passes");
        samples.push(seconds);
    }
    println!("{}", serde_json::to_string(&Run {
        method: method.to_string(), ticks: total, symbols: SYMBOLS, market_timestamp_bytes,
        setup_seconds, index_bytes, runtime_scheduler_bytes, build_working_bytes,
        rss_before_build, rss_after_build, peak_rss_after_build,
        replay_seconds: median(samples.clone()), replay_samples: samples, result: first_result,
    })?);
    Ok(())
}

fn run_all(output: &Path, total: usize, rounds: usize, passes: usize) -> Result<()> {
    ensure!(total >= SYMBOLS && rounds > 0 && passes > 0, "Invalid benchmark sizes");
    ensure!(!output.exists(), "Output report already exists: {}", output.display());
    let executable = std::env::current_exe()?;
    let mut all = Vec::<Run>::new();
    for round in 0..rounds {
        for position in 0..METHODS.len() {
            let method = METHODS[(round + position) % METHODS.len()];
            let child = Command::new(&executable).arg("worker").arg(method).arg(total.to_string()).arg(passes.to_string()).output()?;
            ensure!(child.status.success(), "Worker failed: {}", String::from_utf8_lossy(&child.stderr));
            let run: Run = serde_json::from_slice(&child.stdout)?;
            if let Some(previous) = all.first() {
                ensure!(run.result == previous.result, "Event order differs between schedulers");
            }
            println!("Round {} | {} | {} events, {} timestamp buckets | setup {:.3}ms | replay {:.3}s | index {} bytes | scheduler {} bytes",
                     round + 1, method, run.result.events, run.result.buckets,
                     run.setup_seconds * 1000.0, run.replay_seconds, run.index_bytes, run.runtime_scheduler_bytes);
            all.push(run);
        }
    }
    fs::write(output, serde_json::to_string_pretty(&all)?)?;
    println!("All schedulers produced identical chronological event sequences. Report: {}", output.display());
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.as_slice() {
        [_, mode, method, total, passes] if mode == "worker" => worker(method, total.parse()?, passes.parse()?),
        [_, mode, output, total, rounds, passes] if mode == "all" => run_all(Path::new(output), total.parse()?, rounds.parse()?, passes.parse()?),
        [_, mode, directory, total] if mode == "cache-build" => cache_build(Path::new(directory), total.parse()?),
        [_, mode, directory, total] if mode == "cache-replay" => cache_replay(Path::new(directory), total.parse()?, false),
        [_, mode, directory, total] if mode == "replay-cache" => replay_with_cache(Path::new(directory), total.parse()?, false),
        [_, mode, directory, total] if mode == "replay-cache-json" => replay_with_cache(Path::new(directory), total.parse()?, true),
        [_, mode, directory, total] if mode == "cache-clear-json" => clear_schedule_cache(Path::new(directory), total.parse()?),
        [_, mode, directory, total, report] if mode == "indicator-benchmark" => {
            indicator_benchmark::run(Path::new(directory), total.parse()?, Path::new(report))
        }
        [_, mode, directory, total, report] if mode == "market-state" => {
            market_state_benchmark(Path::new(directory), total.parse()?, Path::new(report))
        }
        [_, mode, directory, total, report] if matches!(mode.as_str(), "execution" | "portfolio" | "fifo-blocks" | "queue-wait" | "compare" | "sandbox") => {
            execution_benchmark(Path::new(directory), total.parse()?, Path::new(report), mode)
        }
        [_, mode, report] if mode == "queue-latency" => execution_replay::latency_benchmark(Path::new(report)),
        _ => bail!("Usage: scheduler_benchmark all REPORT_PATH EVENTS ROUNDS PASSES | cache-build CACHE_DIR EVENTS | cache-replay CACHE_DIR EVENTS | replay-cache CACHE_DIR EVENTS | indicator-benchmark CACHE_DIR EVENTS REPORT_PATH | market-state CACHE_DIR EVENTS REPORT_PATH | execution CACHE_DIR EVENTS REPORT_PATH | portfolio CACHE_DIR EVENTS REPORT_PATH | fifo-blocks CACHE_DIR EVENTS REPORT_PATH | queue-wait CACHE_DIR EVENTS REPORT_PATH | compare CACHE_DIR EVENTS REPORT_PATH | queue-latency REPORT_PATH | sandbox CACHE_DIR EVENTS REPORT_PATH"),
    }
}
