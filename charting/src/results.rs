//! Byte-budgeted storage for chartable runs.
//!
//! One counter covers runs being captured, stored runs and runs pinned by chart
//! readers. A `Charge` holds a run's share and is the last field dropped with
//! it, so bytes return to the budget only after the buffers are freed.

use anyhow::{Result, bail, ensure};
use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

pub const MIB: usize = 1024 * 1024;

fn mib(bytes: usize) -> f64 { bytes as f64 / MIB as f64 }

struct State<T> {
    used: usize,
    evicted: u64,
    runs: VecDeque<(String, Arc<T>, usize)>,
}

pub struct ResultStore<T> {
    limit: usize,
    wait: Duration,
    state: Mutex<State<T>>,
    released: Condvar,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Usage { pub runs: usize, pub used: usize, pub evicted: u64 }

impl<T> ResultStore<T> {
    pub fn new(limit: usize, wait: Duration) -> Arc<Self> {
        Arc::new(Self { limit, wait, released: Condvar::new(),
            state: Mutex::new(State { used: 0, evicted: 0, runs: VecDeque::new() }) })
    }

    pub fn limit(&self) -> usize { self.limit }

    pub fn usage(&self) -> Usage {
        let state = self.lock();
        Usage { runs: state.runs.len(), used: state.used, evicted: state.evicted }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> { self.state.lock().unwrap_or_else(|e| e.into_inner()) }

    /// Reserve bytes before allocating a capture. Waits for active captures and
    /// readers when they hold the space.
    pub fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Charge<T>> {
        ensure!(bytes <= self.limit,
            "This run needs about {:.0} MiB of chart history and the limit is {:.0} MiB. Use Summary only, a shorter date range or fewer instruments, or raise engine.chart_result_mb",
            mib(bytes).ceil(), mib(self.limit));
        self.acquire(bytes, true)?;
        Ok(Charge { store: self.clone(), bytes, spare: 0 })
    }

    fn acquire(&self, bytes: usize, wait_for_captures: bool) -> Result<()> {
        let deadline = Instant::now() + self.wait;
        let mut state = self.lock();
        loop {
            // Compare by subtraction so a huge request cannot overflow.
            let free = self.limit - state.used;
            if bytes <= free {
                state.used += bytes;
                return Ok(());
            }
            // Pins are taken under this lock, so an unpinned run stays unpinned here.
            let (mut idle, mut stored) = (0, 0);
            for (_, run, size) in &state.runs {
                stored += size;
                if Arc::strong_count(run) == 1 { idle += size; }
            }
            if bytes <= free + idle {
                let mut removed = Vec::new();
                let (mut found, mut index) = (free, 0);
                while found < bytes {
                    if Arc::strong_count(&state.runs[index].1) > 1 { index += 1; continue; }
                    let run = state.runs.remove(index).unwrap();
                    found += run.2;
                    removed.push(run);
                }
                state.evicted += removed.len() as u64;
                drop(state);
                // Freeing hundreds of megabytes must not block chart lookups.
                drop(removed);
                state = self.lock();
                continue;
            }
            // Two growing captures could wait for each other forever, so growth
            // only waits when finishing readers alone would make enough room.
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() || (!wait_for_captures && bytes > free + stored) {
                bail!("Chart result memory is in use by other active backtests or charts ({:.0} of {:.0} MiB). Try again shortly, use Summary only, or raise engine.chart_result_mb",
                    mib(state.used), mib(self.limit));
            }
            state = self.released.wait_timeout(state, remaining).unwrap_or_else(|e| e.into_inner()).0;
        }
    }

    fn release(&self, bytes: usize) {
        self.lock().used -= bytes;
        self.released.notify_all();
    }

    /// Publish a run. Its charge must already cover `bytes`. It replaces an
    /// earlier run with the same id.
    pub fn insert(&self, id: String, run: T, bytes: usize) {
        let mut state = self.lock();
        let earlier = state.runs.iter().position(|(key, _, _)| *key == id).and_then(|index| state.runs.remove(index));
        state.runs.push_back((id, Arc::new(run), bytes));
        // Dropping a run returns its charge, which needs this lock.
        drop(state);
        drop(earlier);
        // The run has become evictable for waiting captures.
        self.released.notify_all();
    }

    /// Pin a run so it cannot be evicted while a chart is being built.
    pub fn get(self: &Arc<Self>, id: &str) -> Option<Pinned<T>> {
        let run = self.lock().runs.iter().find(|(key, _, _)| key == id).map(|(_, run, _)| run.clone())?;
        Some(Pinned { store: self.clone(), run: Some(run) })
    }
}

pub struct Pinned<T> { store: Arc<ResultStore<T>>, run: Option<Arc<T>> }

impl<T> Deref for Pinned<T> {
    type Target = T;
    fn deref(&self) -> &T { self.run.as_ref().unwrap() }
}

impl<T> Drop for Pinned<T> {
    fn drop(&mut self) {
        self.run.take();
        // Pass through the lock so a waiter cannot miss this between its check and wait.
        drop(self.store.lock());
        self.store.released.notify_all();
    }
}

/// A run's share of the budget. `spare` is reserved but not yet allocated.
pub struct Charge<T> { store: Arc<ResultStore<T>>, bytes: usize, spare: usize }

impl<T> Charge<T> {
    #[cfg(test)]
    pub fn bytes(&self) -> usize { self.bytes }

    /// Set aside part of the reservation for buffers that grow during capture.
    pub fn with_spare(mut self, spare: usize) -> Self {
        debug_assert!(spare <= self.bytes);
        self.spare = spare;
        self
    }

    /// Cover a new allocation, extending the reservation when the spare runs out.
    pub fn take(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.spare {
            let extra = bytes - self.spare;
            self.store.acquire(extra, false)?;
            self.bytes += extra;
            self.spare += extra;
        }
        self.spare -= bytes;
        Ok(())
    }

    /// Return a freed allocation to the spare.
    pub fn give_back(&mut self, bytes: usize) { self.spare += bytes; }

    /// Match the reservation to the finished run's allocated size.
    pub fn settle(&mut self, actual: usize) -> Result<()> {
        if actual > self.bytes {
            self.store.acquire(actual - self.bytes, false)?;
        } else {
            self.store.release(self.bytes - actual);
        }
        self.bytes = actual;
        self.spare = 0;
        Ok(())
    }
}

impl<T> Drop for Charge<T> {
    fn drop(&mut self) { self.store.release(self.bytes); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    // Buffers precede the charge, as in a real run.
    struct Run { data: Vec<u8>, _charge: Charge<Run> }

    fn store(limit: usize, wait_ms: u64) -> Arc<ResultStore<Run>> {
        ResultStore::new(limit, Duration::from_millis(wait_ms))
    }

    fn add(store: &Arc<ResultStore<Run>>, id: &str, bytes: usize) -> Result<()> {
        let charge = store.reserve(bytes)?;
        store.insert(id.into(), Run { data: vec![7; bytes], _charge: charge }, bytes);
        Ok(())
    }

    #[test]
    fn evicts_oldest_and_only_when_needed() -> Result<()> {
        let store = store(100, 0);
        for id in ["a", "b", "c"] { add(&store, id, 30)?; }
        add(&store, "fits", 10)?;
        assert_eq!(store.usage(), Usage { runs: 4, used: 100, evicted: 0 });
        add(&store, "d", 31)?;
        assert!(store.get("a").is_none() && store.get("b").is_none());
        assert!(["c", "fits", "d"].iter().all(|id| store.get(id).is_some()));
        assert_eq!(store.usage(), Usage { runs: 3, used: 71, evicted: 2 });
        Ok(())
    }

    #[test]
    fn a_run_replaces_the_one_with_its_id() -> Result<()> {
        let store = store(100, 0);
        for (id, bytes) in [("a", 30), ("b", 20), ("a", 40)] { add(&store, id, bytes)?; }
        assert_eq!(store.usage(), Usage { runs: 2, used: 60, evicted: 0 });
        let reader = store.get("a").unwrap();
        add(&store, "a", 40)?;
        assert_eq!(store.usage(), Usage { runs: 2, used: 100, evicted: 0 });
        drop(reader);
        assert_eq!(store.usage(), Usage { runs: 2, used: 60, evicted: 0 });
        Ok(())
    }

    #[test]
    fn exact_limit_is_accepted_and_one_byte_more_is_refused_untouched() -> Result<()> {
        let store = store(100, 0);
        add(&store, "a", 40)?;
        let error = add(&store, "large", 101).unwrap_err().to_string();
        assert!(error.contains("Summary only") && error.contains("engine.chart_result_mb"));
        assert!(store.reserve(usize::MAX).is_err());
        assert!(store.get("a").is_some());
        add(&store, "full", 100)?;
        assert_eq!(store.usage(), Usage { runs: 1, used: 100, evicted: 1 });
        Ok(())
    }

    #[test]
    fn pinned_runs_survive_and_block_until_released() -> Result<()> {
        let store = store(100, 5_000);
        add(&store, "a", 60)?;
        add(&store, "b", 40)?;
        let reader = store.get("a").unwrap();
        // The older run is being read, so the next one is evicted instead.
        add(&store, "c", 40)?;
        assert!(store.get("b").is_none());
        thread::scope(|scope| {
            let writer = scope.spawn(|| add(&store, "d", 70));
            thread::sleep(Duration::from_millis(50));
            assert!(!writer.is_finished());
            assert_eq!(store.usage().used, 100);
            assert!(store.get("c").is_some(), "Nothing is evicted while eviction cannot help");
            assert!(reader.data.iter().all(|&byte| byte == 7));
            drop(reader);
            writer.join().unwrap()
        })?;
        assert!(store.get("a").is_none() && store.get("d").is_some());
        assert!(store.usage().used <= 100);
        Ok(())
    }

    #[test]
    fn waiting_capture_times_out_with_an_error() -> Result<()> {
        let store = store(100, 20);
        let active = store.reserve(80)?;
        assert!(store.reserve(30).err().unwrap().to_string().contains("in use"));
        assert_eq!(store.usage().used, 80);
        drop(active);
        assert_eq!(store.reserve(100)?.bytes(), 100);
        assert_eq!(store.usage().used, 0);
        Ok(())
    }

    #[test]
    fn growth_uses_spare_then_budget_and_never_waits_for_captures() -> Result<()> {
        let store = store(100, 60_000);
        add(&store, "old", 30)?;
        let mut charge = store.reserve(50)?.with_spare(10);
        charge.take(10)?;
        assert_eq!(store.usage().used, 80);
        charge.take(25)?;
        assert_eq!(store.usage(), Usage { runs: 0, used: 75, evicted: 1 });
        let other = store.reserve(20)?;
        let started = Instant::now();
        assert!(charge.take(10).is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        drop(other);
        charge.give_back(25);
        charge.take(25)?;
        assert_eq!(charge.bytes(), 75);
        charge.settle(60)?;
        assert_eq!(store.usage().used, 60);
        drop(charge);
        assert_eq!(store.usage().used, 0);
        Ok(())
    }

    #[test]
    fn concurrent_captures_and_readers_stay_within_budget() {
        let store = store(1000, 30_000);
        let peak = AtomicUsize::new(0);
        thread::scope(|scope| {
            for worker in 0..4usize {
                let (store, peak) = (&store, &peak);
                scope.spawn(move || for step in 0..200usize {
                    let bytes = 100 + (worker * 37 + step * 53) % 150;
                    let id = format!("{worker}-{step}");
                    add(store, &id, bytes).unwrap();
                    peak.fetch_max(store.usage().used, Ordering::Relaxed);
                    if let Some(run) = store.get(&id) {
                        assert!(run.data.len() == bytes && run.data.iter().all(|&byte| byte == 7));
                    }
                });
            }
        });
        assert!(peak.into_inner() <= 1000);
        let state = store.lock();
        assert_eq!(state.used, state.runs.iter().map(|(_, _, bytes)| bytes).sum::<usize>());
    }
}
