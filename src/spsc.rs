//! Fixed-capacity, reusable single-producer/single-consumer event slots.

use std::cell::UnsafeCell;
use std::sync::{Arc, Condvar, Mutex};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitPolicy {
    Spin,
    Yield,
    Adaptive { spin_attempts: u32, yield_attempts: u32 },
}

pub const DEFAULT_WAIT_POLICY: WaitPolicy = WaitPolicy::Adaptive { spin_attempts: 128, yield_attempts: 32 };

/// Only the adaptive path uses a blocking wait. The atomic exchange before
/// checking readiness pairs with publication's exchange below. Either the
/// waiter observes the publication, or the publisher observes a waiter.
struct Parker {
    waiting: AtomicBool,
    gate: Mutex<()>,
    ready: Condvar,
}

impl Parker {
    fn new() -> Self { Self { waiting: AtomicBool::new(false), gate: Mutex::new(()), ready: Condvar::new() } }

    #[cold]
    fn park(&self, available: impl FnOnce() -> bool) {
        let guard = self.gate.lock().unwrap_or_else(|error| error.into_inner());
        self.waiting.swap(true, Ordering::AcqRel);
        let _guard = if available() {
            guard
        } else {
            // A publisher that sees waiting=true holds the same mutex while
            // notifying. It cannot signal between the readiness check and
            // the atomic release-and-sleep of Condvar::wait.
            self.ready.wait(guard).unwrap_or_else(|error| error.into_inner())
        };
        self.waiting.store(false, Ordering::Release);
    }

    #[inline]
    fn notify(&self) {
        // An unconditional RMW is necessary for the readiness handshake even
        // when there is no waiter. The OS wake-up path is used only on demand.
        if self.waiting.swap(false, Ordering::AcqRel) {
            let _guard = self.gate.lock().unwrap_or_else(|error| error.into_inner());
            self.ready.notify_one();
        }
    }
}

#[repr(align(128))]
struct Endpoint {
    position: AtomicUsize,
    closed: AtomicBool,
    parker: Parker,
}

impl Endpoint {
    fn new() -> Self { Self { position: AtomicUsize::new(0), closed: AtomicBool::new(false), parker: Parker::new() } }

    #[inline]
    fn wait(&self, policy: WaitPolicy, attempts: &mut u32, available: impl FnOnce() -> bool) {
        match policy {
            WaitPolicy::Spin => std::hint::spin_loop(),
            WaitPolicy::Yield => std::thread::yield_now(),
            WaitPolicy::Adaptive { spin_attempts, yield_attempts } => {
                if *attempts < spin_attempts {
                    *attempts += 1;
                    std::hint::spin_loop();
                } else if *attempts < spin_attempts.saturating_add(yield_attempts) {
                    *attempts += 1;
                    std::thread::yield_now();
                } else {
                    self.parker.park(available);
                }
            }
        }
    }

    #[inline]
    fn notify(&self, policy: WaitPolicy) {
        if matches!(policy, WaitPolicy::Adaptive { .. }) { self.parker.notify(); }
    }
}

struct Shared<T> {
    written: Endpoint,
    released: Endpoint,
    slots: Box<[UnsafeCell<T>]>,
    mask: usize,
    policy: WaitPolicy,
}

// Each slot has exactly one owner at a time. The producer owns an unpublished
// slot, publishes it with Release, and may reuse it only after the consumer's
// Release. The corresponding Acquire operations establish the data handoff.
// Endpoints cannot be cloned and callbacks cannot return references to a slot.
unsafe impl<T: Send> Sync for Shared<T> {}

pub struct Producer<T> {
    shared: Arc<Shared<T>>,
    write: usize,
    cached_read: usize,
}

pub struct Consumer<T> {
    shared: Arc<Shared<T>>,
    read: usize,
    cached_write: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidCapacity;

#[derive(Debug, PartialEq, Eq)]
pub enum PublishError<E> {
    Disconnected,
    Fill(E),
}

/// Construct a queue of reusable slots. Power-of-two capacity enables a mask
/// for wraparound. The factory runs only during queue initialization.
pub fn channel<T: Send>(capacity: usize, make: impl FnMut() -> T)
    -> Result<(Producer<T>, Consumer<T>), InvalidCapacity>
{
    channel_with_wait(capacity, DEFAULT_WAIT_POLICY, make)
}

pub fn channel_with_wait<T: Send>(capacity: usize, policy: WaitPolicy, mut make: impl FnMut() -> T)
    -> Result<(Producer<T>, Consumer<T>), InvalidCapacity>
{
    if !capacity.is_power_of_two() || capacity > isize::MAX as usize {
        return Err(InvalidCapacity);
    }
    let slots = (0..capacity).map(|_| UnsafeCell::new(make())).collect::<Vec<_>>().into_boxed_slice();
    let shared = Arc::new(Shared { written: Endpoint::new(), released: Endpoint::new(), slots, mask: capacity - 1, policy });
    Ok((Producer { shared: shared.clone(), write: 0, cached_read: 0 },
        Consumer { shared, read: 0, cached_write: 0 }))
}

impl<T: Send> Producer<T> {
    /// Wait for a free slot, fill it in place and publish it. A failed fill
    /// leaves the slot unpublished, and a closed consumer unblocks the writer.
    #[inline]
    pub fn publish<R, E>(&mut self, fill: impl FnOnce(&mut T) -> Result<R, E>) -> Result<R, PublishError<E>> {
        let capacity = self.shared.slots.len();
        let mut attempts = 0;
        loop {
            if self.shared.released.closed.load(Ordering::Acquire) {
                return Err(PublishError::Disconnected);
            }
            if self.write.wrapping_sub(self.cached_read) < capacity { break; }
            self.cached_read = self.shared.released.position.load(Ordering::Acquire);
            if self.write.wrapping_sub(self.cached_read) < capacity { break; }
            self.shared.released.wait(self.shared.policy, &mut attempts, || {
                self.shared.released.closed.load(Ordering::Acquire)
                    || self.write.wrapping_sub(self.shared.released.position.load(Ordering::Acquire)) < capacity
            });
        }
        let index = self.write & self.shared.mask;
        // SAFETY: this slot is outside the unread range, and there is only one
        // producer. An Acquire from released.position precedes any reuse.
        let slot = unsafe { &mut *self.shared.slots[index].get() };
        let result = fill(slot).map_err(PublishError::Fill)?;
        self.write = self.write.wrapping_add(1);
        self.shared.written.position.store(self.write, Ordering::Release);
        self.shared.written.notify(self.shared.policy);
        Ok(result)
    }
}

impl<T: Send> Producer<T> {
    /// Publish only if a slot is free now. `None` means the queue is full, and
    /// `fill` has not run. Live feeds use this so a slow reader cannot stall them.
    #[inline]
    pub fn try_publish<R, E>(&mut self, fill: impl FnOnce(&mut T) -> Result<R, E>) -> Result<Option<R>, PublishError<E>> {
        if self.write.wrapping_sub(self.cached_read) == self.shared.slots.len() {
            self.cached_read = self.shared.released.position.load(Ordering::Acquire);
            if self.write.wrapping_sub(self.cached_read) == self.shared.slots.len() {
                return if self.shared.released.closed.load(Ordering::Acquire) { Err(PublishError::Disconnected) } else { Ok(None) };
            }
        }
        // Only this producer fills slots, so the free one is still free.
        self.publish(fill).map(Some)
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.shared.written.closed.store(true, Ordering::Release);
        self.shared.written.notify(self.shared.policy);
    }
}

impl<T: Send> Consumer<T> {
    /// Whether a `receive` now would have to wait.
    #[inline]
    pub fn is_empty(&self) -> bool { self.read == self.shared.written.position.load(Ordering::Acquire) }

    /// Wait for the next published slot, read it and release it for reuse.
    /// A closed producer is drained before this returns None.
    #[inline]
    pub fn receive<R>(&mut self, consume: impl FnOnce(&T) -> R) -> Option<R> {
        self.receive_mut(|slot| consume(slot))
    }

    /// The consumer may replace owned slot payloads before releasing the slot.
    /// This lets it retain a snapshot and recycle its previous allocation.
    #[inline]
    pub fn receive_mut<R>(&mut self, consume: impl FnOnce(&mut T) -> R) -> Option<R> {
        let mut attempts = 0;
        loop {
            if self.read != self.cached_write { break; }
            self.cached_write = self.shared.written.position.load(Ordering::Acquire);
            if self.read != self.cached_write { break; }
            if self.shared.written.closed.load(Ordering::Acquire) {
                // Re-read after observing close: all final publications happened
                // before the producer's Release store to closed.
                self.cached_write = self.shared.written.position.load(Ordering::Acquire);
                if self.read == self.cached_write { return None; }
                break;
            }
            self.shared.written.wait(self.shared.policy, &mut attempts, || {
                self.shared.written.closed.load(Ordering::Acquire)
                    || self.read != self.shared.written.position.load(Ordering::Acquire)
            });
        }
        let index = self.read & self.shared.mask;
        // SAFETY: this slot was published and has not been released. Only this
        // consumer accesses it until the Release below.
        let slot = unsafe { &mut *self.shared.slots[index].get() };
        let result = consume(slot);
        self.read = self.read.wrapping_add(1);
        self.shared.released.position.store(self.read, Ordering::Release);
        self.shared.released.notify(self.shared.policy);
        Some(result)
    }
}

impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        self.shared.released.closed.store(true, Ordering::Release);
        self.shared.released.notify(self.shared.policy);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;

    #[test]
    fn threaded_fifo_preserves_order_over_many_wraparounds() {
        for policy in [WaitPolicy::Spin, WaitPolicy::Yield, DEFAULT_WAIT_POLICY, WaitPolicy::Adaptive { spin_attempts: 0, yield_attempts: 0 }] {
            let (mut producer, mut consumer) = channel_with_wait(4, policy, || Vec::<usize>::with_capacity(2)).unwrap();
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    for value in 0..10_000 {
                        producer.publish(|slot| {
                            slot.clear();
                            slot.extend_from_slice(&[value, value + 1]);
                            Ok::<_, Infallible>(())
                        }).unwrap();
                    }
                });
                for value in 0..10_000 {
                    assert_eq!(consumer.receive(|slot| (slot[0], slot[1], slot.capacity())), Some((value, value + 1, 2)));
                }
                assert_eq!(consumer.receive(|slot| slot.len()), None);
            });
        }
    }

    #[test]
    fn failed_fill_is_not_published() {
        let (mut producer, mut consumer) = channel(1, || 0).unwrap();
        assert_eq!(producer.publish(|slot| { *slot = 9; Err::<(), _>("invalid") }), Err(PublishError::Fill("invalid")));
        producer.publish(|slot| { *slot = 7; Ok::<_, Infallible>(()) }).unwrap();
        drop(producer);
        assert_eq!(consumer.receive(|slot| *slot), Some(7));
        assert_eq!(consumer.receive(|slot| *slot), None);
    }

    #[test]
    fn try_publish_reports_a_full_queue_without_waiting() {
        let (mut producer, mut consumer) = channel(2, || 0).unwrap();
        let mut offer = |value| producer.try_publish(|slot| { *slot = value; Ok::<_, Infallible>(()) });
        assert!(consumer.is_empty());
        assert_eq!((offer(1), offer(2), offer(3)), (Ok(Some(())), Ok(Some(())), Ok(None)));
        assert_eq!(consumer.receive(|value| *value), Some(1));
        assert_eq!(offer(4), Ok(Some(())));
        assert_eq!((consumer.receive(|value| *value), consumer.is_empty()), (Some(2), false));
        assert_eq!((consumer.receive(|value| *value), consumer.is_empty()), (Some(4), true));
        assert_eq!((offer(5), offer(6)), (Ok(Some(())), Ok(Some(()))));
        drop(consumer);
        assert_eq!(offer(7), Err(PublishError::Disconnected));
    }

    #[test]
    fn disconnected_consumer_unblocks_producer() {
        let (mut producer, consumer) = channel(1, || 0).unwrap();
        producer.publish(|slot| { *slot = 2; Ok::<_, Infallible>(()) }).unwrap();
        drop(consumer);
        assert_eq!(producer.publish(|_| Ok::<_, Infallible>(())), Err(PublishError::Disconnected));
        assert!(channel(3, || 0).is_err());
    }

    fn await_waiter(waiting: &AtomicBool) {
        let started = std::time::Instant::now();
        while !waiting.load(Ordering::Acquire) {
            assert!(started.elapsed() < std::time::Duration::from_secs(5), "Endpoint did not enter parked wait");
            std::thread::yield_now();
        }
    }

    #[test]
    fn parked_consumer_wakes_on_publication_and_producer_close() {
        let policy = WaitPolicy::Adaptive { spin_attempts: 0, yield_attempts: 0 };
        let (mut producer, mut consumer) = channel_with_wait(1, policy, || 0).unwrap();
        let shared = producer.shared.clone();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                assert_eq!(consumer.receive(|value| *value), Some(42));
                assert_eq!(consumer.receive(|value| *value), None);
            });
            await_waiter(&shared.written.parker.waiting);
            producer.publish(|value| { *value = 42; Ok::<_, Infallible>(()) }).unwrap();
            await_waiter(&shared.written.parker.waiting);
            drop(producer);
        });
    }

    #[test]
    fn parked_producer_wakes_when_slot_is_released_or_consumer_closes() {
        let policy = WaitPolicy::Adaptive { spin_attempts: 0, yield_attempts: 0 };
        let (mut producer, mut consumer) = channel_with_wait(1, policy, || 0).unwrap();
        producer.publish(|value| { *value = 1; Ok::<_, Infallible>(()) }).unwrap();
        let shared = producer.shared.clone();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                producer.publish(|value| { *value = 2; Ok::<_, Infallible>(()) }).unwrap();
                assert_eq!(producer.publish(|_| Ok::<_, Infallible>(())), Err(PublishError::Disconnected));
            });
            await_waiter(&shared.released.parker.waiting);
            assert_eq!(consumer.receive(|value| *value), Some(1));
            await_waiter(&shared.released.parker.waiting);
            drop(consumer);
        });
    }
}
