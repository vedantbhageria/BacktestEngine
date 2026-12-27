//! Hands each live event to every connected strategy and the recorder.

use backtest_engine::market::MarketRegistry;
use backtest_engine::spsc::{self, Consumer, Producer, PublishError};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::event::{Body, LiveEvent};

/// What happened to one event offered to a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offer { Taken, Full, Closed }

/// One connection from the hub. The queue below connects threads of this
/// program. A socket or pipe to another program would be another `Outlet`.
/// `offer` must return at once, whether or not the reader keeps up.
pub trait Outlet: Send {
    fn offer(&mut self, event: &LiveEvent) -> Offer;
    /// Called before the hub drops a connection that could not keep up.
    fn fell_behind(&mut self) {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenFull {
    /// Drop the connection. A strategy that missed prices would go on with
    /// wrong indicators, so it is stopped and told instead.
    Disconnect,
    /// Leave the event out and carry on. The reader sees the number jump.
    Skip,
    /// Hold up the feed. For replays and tests, never for a real feed.
    Wait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State { Connected, FellBehind, Closed }

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionStatus {
    pub name: String,
    pub state: State,
    pub sent: u64,
    /// Events published since it connected that it did not receive.
    pub missed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedError {
    Empty,
    UnknownInstrument,
    /// Earlier than the previous event. The adapter must put events in order.
    OutOfOrder,
    /// Events published together must have the same time and kind.
    MixedBatch,
    /// Impossible prices or times, or a trade time finer than a microsecond.
    Invalid,
    /// Too far in the future to be true. Believing it would make every correct
    /// event after it look old.
    FarAhead,
}

impl std::fmt::Display for FeedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for FeedError {}

struct Connection { status: ConnectionStatus, when_full: WhenFull, takes_late: bool, outlet: Option<Box<dyn Outlet>> }

/// Lives on the feed's thread. Dropping it ends every connection normally.
pub struct Hub {
    instruments: Vec<usize>,
    connections: Vec<Connection>,
    sequence: u64,
    time_ns: i64,
}

impl Hub {
    pub fn new(registry: &MarketRegistry) -> Self {
        Self { instruments: registry.markets().iter().map(|market| market.len()).collect(),
               connections: Vec::new(), sequence: 0, time_ns: i64::MIN }
    }

    /// A queue of its own for one strategy. `capacity` is a power of two.
    pub fn strategy(&mut self, name: &str, capacity: usize) -> Result<Inbox, spsc::InvalidCapacity> {
        self.queue(name, capacity, WhenFull::Disconnect)
    }

    /// A queue for the recorder. It never delays the feed, and it also gets
    /// events that are too late for strategies.
    pub fn recorder(&mut self, capacity: usize) -> Result<Inbox, spsc::InvalidCapacity> {
        let inbox = self.queue("recorder", capacity, WhenFull::Skip)?;
        self.connections.last_mut().expect("New connection").takes_late = true;
        Ok(inbox)
    }

    pub fn queue(&mut self, name: &str, capacity: usize, when_full: WhenFull) -> Result<Inbox, spsc::InvalidCapacity> {
        let (queue, inbox) = spsc::channel(capacity, || None)?;
        let link = Arc::new(Link { fell_behind: AtomicBool::new(false), last_offered: AtomicU64::new(self.sequence) });
        self.connect(name, when_full, Box::new(QueueOutlet { queue, link: link.clone() }));
        Ok(Inbox { queue: inbox, first: self.sequence, link })
    }

    pub fn connect(&mut self, name: &str, when_full: WhenFull, outlet: Box<dyn Outlet>) {
        let status = ConnectionStatus { name: name.to_owned(), state: State::Connected, sent: 0, missed: 0 };
        self.connections.push(Connection { status, when_full, takes_late: false, outlet: Some(outlet) });
    }

    /// Send everything that happened at one moment. A strategy sees the events
    /// together, as in a backtest. A rejected call sends nothing.
    pub fn publish(&mut self, events: &[LiveEvent]) -> Result<(), FeedError> {
        self.check(events)?;
        for (index, event) in events.iter().enumerate() {
            self.sequence += 1;
            let event = LiveEvent { sequence: self.sequence, more: index + 1 < events.len(), ..*event };
            for connection in &mut self.connections { connection.send(&event); }
        }
        self.time_ns = events[0].time_ns;
        Ok(())
    }

    /// Send an event that is older than the last one. Only the recorder can use
    /// it. With `tell_strategies`, the others get a gap in its place.
    pub fn publish_late(&mut self, event: &LiveEvent, tell_strategies: bool) -> Result<(), FeedError> {
        self.valid(event)?;
        self.sequence += 1;
        let event = LiveEvent { sequence: self.sequence, more: false, ..*event };
        for connection in &mut self.connections {
            if connection.takes_late { connection.send(&event); }
            else {
                connection.status.missed += 1;
                if tell_strategies && connection.outlet.is_some() { connection.send(&LiveEvent { body: Body::Gap, ..event }); }
            }
        }
        Ok(())
    }

    /// Record a candle or opening price that strategies already have.
    pub(crate) fn publish_repeated(&mut self, event: &LiveEvent) {
        self.sequence += 1;
        let event = LiveEvent { sequence: self.sequence, more: false, ..*event };
        for connection in self.connections.iter_mut().filter(|connection| connection.takes_late) { connection.send(&event); }
    }

    pub(crate) fn instrument_counts(&self) -> &[usize] { &self.instruments }

    /// Time of the last event sent in order.
    pub fn time_ns(&self) -> i64 { self.time_ns }

    pub fn status(&self) -> impl Iterator<Item = &ConnectionStatus> { self.connections.iter().map(|connection| &connection.status) }

    fn check(&self, events: &[LiveEvent]) -> Result<(), FeedError> {
        let first = events.first().ok_or(FeedError::Empty)?;
        if first.time_ns < self.time_ns { return Err(FeedError::OutOfOrder); }
        for event in events {
            self.valid(event)?;
            if event.time_ns != first.time_ns || std::mem::discriminant(&event.body) != std::mem::discriminant(&first.body) {
                return Err(FeedError::MixedBatch);
            }
        }
        Ok(())
    }

    /// Whether this event makes sense by itself.
    pub(crate) fn valid(&self, event: &LiveEvent) -> Result<(), FeedError> {
        if self.instruments.get(event.instrument.market as usize).is_none_or(|&count| event.instrument.slot as usize >= count) {
            return Err(FeedError::UnknownInstrument);
        }
        // A price of zero would stop the engine of every strategy.
        let valid = match event.body {
            Body::Open { price } => event.start_ns == event.time_ns && price > 0,
            Body::Candle { open, high, low, close, .. } => {
                event.start_ns < event.time_ns && low > 0 && low <= open.min(close) && high >= open.max(close)
            }
            // Tick files store microseconds.
            Body::Trade { price, .. } => event.start_ns == event.time_ns && event.time_ns % 1000 == 0 && price > 0,
            Body::Gap => event.start_ns <= event.time_ns,
        };
        if valid { Ok(()) } else { Err(FeedError::Invalid) }
    }
}

impl Connection {
    fn send(&mut self, event: &LiveEvent) {
        let state = loop {
            let Some(outlet) = &mut self.outlet else { break self.status.state };
            match (outlet.offer(event), self.when_full) {
                (Offer::Taken, _) => { self.status.sent += 1; return; }
                (Offer::Closed, _) => break State::Closed,
                (Offer::Full, WhenFull::Wait) => std::thread::yield_now(),
                (Offer::Full, WhenFull::Skip) => { self.status.missed += 1; return; }
                (Offer::Full, WhenFull::Disconnect) => { outlet.fell_behind(); break State::FellBehind; }
            }
        };
        self.outlet = None;
        self.status.state = state;
        self.status.missed += 1;
    }
}

/// What the reader needs to know besides the events in the queue.
struct Link { fell_behind: AtomicBool, last_offered: AtomicU64 }

struct QueueOutlet { queue: Producer<Option<LiveEvent>>, link: Arc<Link> }

impl Outlet for QueueOutlet {
    fn offer(&mut self, event: &LiveEvent) -> Offer {
        self.link.last_offered.store(event.sequence, Ordering::Release);
        match self.queue.try_publish(|slot| { *slot = Some(*event); Ok::<_, Infallible>(()) }) {
            Ok(Some(())) => Offer::Taken,
            Ok(None) => Offer::Full,
            Err(PublishError::Disconnected) => Offer::Closed,
            Err(PublishError::Fill(never)) => match never {},
        }
    }
    fn fell_behind(&mut self) { self.link.fell_behind.store(true, Ordering::Release); }
}

/// Why no more events will come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End { FeedFinished, FellBehind }

/// The receiving end of one queue.
pub struct Inbox { queue: Consumer<Option<LiveEvent>>, first: u64, link: Arc<Link> }

impl Inbox {
    /// Wait for the next event. Everything already queued arrives before the end.
    pub fn receive(&mut self) -> Result<LiveEvent, End> {
        // A slot is only published after it was filled.
        match self.queue.receive(|slot| slot.expect("Published live event")) {
            Some(event) => Ok(event),
            None if self.link.fell_behind.load(Ordering::Acquire) => Err(End::FellBehind),
            None => Err(End::FeedFinished),
        }
    }
    pub fn is_empty(&self) -> bool { self.queue.is_empty() }
    /// Number of the last event before this inbox was connected.
    pub fn connected_after(&self) -> u64 { self.first }
    /// Number of the newest event meant for this inbox, even if it did not fit.
    pub fn last_offered(&self) -> u64 { self.link.last_offered.load(Ordering::Acquire) }
}
