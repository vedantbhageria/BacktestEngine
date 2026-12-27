//! Puts the messages of many exchange streams into one clean order.
//!
//! With hundreds of streams, messages overtake each other, repeat, and are
//! sometimes wrong. The hub and the engine need events in time order, so the
//! feed holds each event for a moment and then sends everything up to its time.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use crate::event::{Body, LiveEvent};
use crate::hub::{FeedError, Hub};

#[derive(Debug, Clone, Copy)]
pub struct FeedSettings {
    /// How long to hold an event so that older ones can still arrive. This
    /// delays strategies by the same time. Later events are only recorded.
    pub hold: Duration,
    /// Refuse events dated further ahead of this computer's clock.
    pub max_ahead: Duration,
}

impl Default for FeedSettings {
    fn default() -> Self { Self { hold: Duration::from_millis(250), max_ahead: Duration::from_secs(60) } }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FeedReport {
    pub received: u64,
    /// Arrived too late for strategies. They were still recorded.
    pub late: u64,
    /// A candle or opening price for a time the strategies already had. These
    /// were recorded too, so that a difference is noticed.
    pub repeated: u64,
    /// Neither sent nor recorded, with the latest reason.
    pub refused: u64,
    pub last_refusal: Option<(LiveEvent, FeedError)>,
}

type Key = (i64, u8, i64, u32, u32, u64);
struct Held { key: Key, event: LiveEvent }
impl PartialEq for Held { fn eq(&self, other: &Self) -> bool { self.key == other.key } }
impl Eq for Held {}
impl PartialOrd for Held { fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) } }
impl Ord for Held { fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.key.cmp(&other.key) } }

/// Times of the last candle and opening price sent to strategies.
#[derive(Clone, Copy)]
struct Last { candle: i64, open: i64 }

pub struct Feed {
    hub: Hub,
    settings: FeedSettings,
    started: Instant,
    held: BinaryHeap<Reverse<Held>>,
    /// Arrival and event time, in order of arrival.
    arrivals: VecDeque<(Duration, i64)>,
    last: Vec<Vec<Last>>,
    moment: Vec<LiveEvent>,
    report: FeedReport,
}

impl Feed {
    /// Connect the strategies and the recorder to the hub first.
    pub fn new(hub: Hub, settings: FeedSettings) -> Self {
        let last = hub.instrument_counts().iter().map(|&count| vec![Last { candle: i64::MIN, open: i64::MIN }; count]).collect();
        Self { hub, settings, started: Instant::now(), held: BinaryHeap::new(), arrivals: VecDeque::new(), last,
               moment: Vec::new(), report: FeedReport::default() }
    }

    pub fn hub(&self) -> &Hub { &self.hub }
    pub fn report(&self) -> &FeedReport { &self.report }

    /// Take events from any number of connections until all senders are gone.
    /// `watch` is called about every `interval`, to show or log the state.
    pub fn run(mut self, events: &Receiver<LiveEvent>, interval: Duration, mut watch: impl FnMut(&Feed)) -> FeedReport {
        let mut watched = Instant::now();
        loop {
            let until_watch = interval.saturating_sub(watched.elapsed());
            match events.recv_timeout(self.next_release().map_or(until_watch, |due| due.min(until_watch))) {
                // A refusal is counted. It must not affect other instruments.
                Ok(event) => { let _ = self.receive(event); }
                Err(RecvTimeoutError::Timeout) => self.release(),
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if watched.elapsed() >= interval {
                watch(&self);
                watched = Instant::now();
            }
        }
        self.finish()
    }

    /// Take one event, and send those that were held long enough. An error
    /// concerns this event only.
    pub fn receive(&mut self, event: LiveEvent) -> Result<(), FeedError> {
        let clock_ns = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |time| time.as_nanos() as i64);
        self.receive_at(event, self.started.elapsed(), clock_ns)
    }

    /// Send events that were held long enough. Call it when nothing arrives.
    pub fn release(&mut self) { self.release_at(self.started.elapsed()); }

    /// Time until `release` has something to do.
    pub fn next_release(&self) -> Option<Duration> {
        self.arrivals.front().map(|(arrived, _)| (*arrived + self.settings.hold).saturating_sub(self.started.elapsed()))
    }

    /// Send everything still held and end the feed.
    pub fn finish(mut self) -> FeedReport {
        self.send_until(i64::MAX);
        self.report
    }

    fn receive_at(&mut self, event: LiveEvent, now: Duration, clock_ns: i64) -> Result<(), FeedError> {
        self.report.received += 1;
        let result = self.hold(event, now, clock_ns);
        if let Err(error) = result {
            self.report.refused += 1;
            self.report.last_refusal = Some((event, error));
        }
        self.release_at(now);
        result
    }

    fn hold(&mut self, event: LiveEvent, now: Duration, clock_ns: i64) -> Result<(), FeedError> {
        self.hub.valid(&event)?;
        if event.time_ns.saturating_sub(clock_ns) > self.settings.max_ahead.as_nanos() as i64 { return Err(FeedError::FarAhead); }
        if event.time_ns < self.hub.time_ns() {
            let last = &self.last[event.instrument.market as usize][event.instrument.slot as usize];
            // Strategies must know that a candle is missing.
            let missed = matches!(event.body, Body::Candle { .. }) && event.time_ns > last.candle;
            self.report.late += 1;
            return self.hub.publish_late(&event, missed);
        }
        // The order of a replay. At one moment candles close before the next
        // ones open, and instruments follow each other by number.
        let kind = match event.body { Body::Gap => 0, Body::Candle { .. } => 1, Body::Open { .. } => 2, Body::Trade { .. } => 3 };
        let start = if kind == 1 { event.start_ns } else { 0 };
        let key = (event.time_ns, kind, start, event.instrument.market, event.instrument.slot, self.report.received);
        self.held.push(Reverse(Held { key, event }));
        self.arrivals.push_back((now, event.time_ns));
        Ok(())
    }

    fn release_at(&mut self, now: Duration) {
        let mut until = None;
        while let Some(&(arrived, time_ns)) = self.arrivals.front().filter(|(arrived, _)| *arrived + self.settings.hold <= now) {
            debug_assert!(arrived <= now);
            until = until.max(Some(time_ns));
            self.arrivals.pop_front();
        }
        if let Some(until) = until { self.send_until(until); }
    }

    fn send_until(&mut self, until: i64) {
        while let Some(Reverse(first)) = self.held.peek().filter(|Reverse(held)| held.key.0 <= until) {
            let group = (first.key.0, first.key.1, first.key.2);
            self.moment.clear();
            while let Some(Reverse(held)) = self.held.peek().filter(|Reverse(held)| (held.key.0, held.key.1, held.key.2) == group) {
                let event = held.event;
                self.held.pop();
                let last = &mut self.last[event.instrument.market as usize][event.instrument.slot as usize];
                let sent = match event.body {
                    Body::Candle { .. } => Some(&mut last.candle),
                    Body::Open { .. } => Some(&mut last.open),
                    Body::Trade { .. } | Body::Gap => None,
                };
                if let Some(sent) = sent {
                    if event.time_ns <= *sent {
                        // Two candles for one time would count twice.
                        self.report.repeated += 1;
                        self.hub.publish_repeated(&event);
                        continue;
                    }
                    *sent = event.time_ns;
                }
                self.moment.push(event);
            }
            if !self.moment.is_empty() { self.hub.publish(&self.moment).expect("Checked and sorted events"); }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
    use crate::hub::{Inbox, WhenFull};

    const MINUTE: i64 = 60_000_000_000;

    fn feed() -> (Feed, Inbox, Inbox) {
        let registry = MarketRegistry::new(vec![MarketDefinition::new("T", vec!["A".into(), "B".into()]).unwrap()]).unwrap();
        let mut hub = Hub::new(&registry);
        let strategy = hub.queue("strategy", 64, WhenFull::Disconnect).unwrap();
        let recorder = hub.recorder(64).unwrap();
        (Feed::new(hub, FeedSettings { hold: Duration::from_millis(100), max_ahead: Duration::from_secs(1) }), strategy, recorder)
    }
    fn drain(mut inbox: Inbox) -> Vec<(u32, i64, Body, bool)> {
        std::iter::from_fn(|| inbox.receive().ok()).map(|event| (event.instrument.slot, event.time_ns, event.body, event.more)).collect()
    }
    fn trade(slot: u32, time_ns: i64) -> LiveEvent { LiveEvent::trade(InstrumentId::new(0, slot), time_ns, 5, 1, None) }
    fn candle(slot: u32, end: i64, close: i64) -> LiveEvent { LiveEvent::candle(InstrumentId::new(0, slot), end - MINUTE, end, [5, 9, 1, close], 1) }
    const fn ms(value: u64) -> Duration { Duration::from_millis(value) }

    #[test]
    fn events_leave_in_time_order_after_the_hold() {
        let (mut feed, mut strategy, recorder) = feed();
        let end = 2 * MINUTE;
        // The next minute's first events overtake the closed candles.
        for (at, event) in [(0, trade(1, end + 2000)), (1, LiveEvent::open(InstrumentId::new(0, 0), end, 5)), (2, trade(0, end + 2000)),
                            (90, candle(1, end, 5)), (99, candle(0, end, 6))] {
            feed.receive_at(event, ms(at), end).unwrap();
            assert!(strategy.is_empty());
        }
        feed.release_at(ms(100));
        assert_eq!(strategy.receive().unwrap().time_ns, end);
        assert_eq!(feed.finish(), FeedReport { received: 5, ..Default::default() });
        let sent = drain(recorder);
        assert_eq!(sent.iter().map(|event| (event.0, event.1, event.3)).collect::<Vec<_>>(),
            [(0, end, true), (1, end, false), (0, end, false), (0, end + 2000, true), (1, end + 2000, false)]);
        assert!(matches!((sent[0].2, sent[2].2), (Body::Candle { close: 6, .. }, Body::Open { .. })));
        assert_eq!(drain(strategy).len(), 4);
    }

    #[test]
    fn late_events_are_only_recorded_and_a_late_candle_is_a_gap_for_strategies() {
        let (mut feed, strategy, recorder) = feed();
        let end = 2 * MINUTE;
        feed.receive_at(trade(0, end + 5000), ms(0), end).unwrap();
        feed.release_at(ms(100));
        feed.receive_at(trade(1, end + 4000), ms(101), end).unwrap();
        feed.receive_at(candle(1, end, 5), ms(102), end).unwrap();
        assert_eq!(feed.hub().status().map(|status| (status.sent, status.missed)).collect::<Vec<_>>(), [(2, 2), (3, 0)]);
        assert_eq!(feed.finish().late, 2);
        assert_eq!(drain(strategy).iter().map(|event| (event.1, event.2 == Body::Gap)).collect::<Vec<_>>(), [(end + 5000, false), (end, true)]);
        assert_eq!(drain(recorder).iter().map(|event| (event.1, event.2 == Body::Gap)).collect::<Vec<_>>(), [(end + 5000, false), (end + 4000, false), (end, false)]);
    }

    #[test]
    fn repeats_and_wrong_events_affect_only_themselves() {
        let (mut feed, strategy, recorder) = feed();
        let end = 2 * MINUTE;
        let refused = [(trade(0, end + 2_000_000_000), FeedError::FarAhead), (trade(2, end), FeedError::UnknownInstrument),
                       (LiveEvent::open(InstrumentId::new(0, 0), end, 0), FeedError::Invalid),
                       (LiveEvent::trade(InstrumentId::new(0, 0), end, 0, 1, None), FeedError::Invalid)];
        for (event, error) in refused { assert_eq!(feed.receive_at(event, ms(0), end), Err(error)); }
        // Once within the hold, and once after it was sent.
        feed.receive_at(candle(0, end, 5), ms(0), end).unwrap();
        feed.receive_at(candle(0, end, 5), ms(1), end).unwrap();
        feed.receive_at(candle(1, end, 5), ms(1), end).unwrap();
        feed.release_at(ms(200));
        feed.receive_at(candle(0, end, 5), ms(201), end).unwrap();
        let report = feed.finish();
        assert_eq!((report.received, report.refused, report.repeated, report.late), (8, 4, 2, 0));
        assert_eq!(report.last_refusal.unwrap().1, FeedError::Invalid);
        assert_eq!(drain(strategy).iter().map(|event| (event.0, event.3)).collect::<Vec<_>>(), [(0, true), (1, false)]);
        assert_eq!(drain(recorder).len(), 4);
    }
}
