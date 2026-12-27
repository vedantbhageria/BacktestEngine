# Live data

Passes live prices to strategies, and records them for later backtests. It is
built for 800 instruments streaming at once. There is no connection to a real
exchange yet, so the tests feed it made-up prices.

```mermaid
flowchart LR
    Streams["Exchange connections<br/>one thread each, not built yet"] -.-> Feed["Feed<br/>puts events in order, removes repeats"]
    Feed --> Hub["Hub<br/>checks and numbers every event"]
    Hub --> Q1["Queue"] --> S1["Strategy 1<br/>own thread, indicators, orders and account"]
    Hub --> Q2["Queue"] --> S2["Strategy 2"]
    Hub -.-> Socket["Socket or pipe to another program<br/>possible later"]
    Hub --> Q3["Queue"] --> Recorder["Recorder thread"]
    Recorder --> Log["Log file<br/>one per UTC day"]
    Log --> Convert["Converter thread"] --> Parquet["Parquet<br/>for the app and tick_replay"]
    Convert --> Small["Compressed log"]
```

## Use

The strategy is the same code a backtest runs. Orders are simulated, and the
risk limits and account settings apply as in a backtest.

```rust,no_run
use backtest_engine::event_engine::{SnapshotView, Strategy};
use backtest_engine::indicator_plan::IndicatorPlan;
use backtest_engine::market::{InstrumentId, MarketDefinition, MarketRegistry};
use backtest_engine::order::OrderActions;
use backtest_engine::sandbox::SandboxSettings;
use live_data::*;
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

struct MyStrategy;
impl Strategy for MyStrategy {
    fn on_snapshot(&mut self, _view: &SnapshotView<'_>, _orders: &mut OrderActions<'_>) {}
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let market = MarketDefinition::new("Binance", vec!["BTCUSDT".into()]).unwrap();
    let registry = MarketRegistry::new(vec![market]).unwrap();
    let mut hub = Hub::new(&registry);

    // The recorder has a queue of its own, like any strategy.
    let inbox = hub.recorder(1 << 18).unwrap();
    let recorder = Recorder::start(Path::new("recordings"), &registry, inbox, RecorderSettings::default())?;

    // Repeat this part for each strategy.
    let mut inbox = hub.strategy("my strategy", 1 << 16).unwrap();
    let plan = IndicatorPlan::new(vec![]).unwrap();
    let (engine, simulator) = SandboxSettings::default().create_engine(&registry, 0, MyStrategy).unwrap();
    let mut runner = StrategyRunner::new(&plan, &registry, engine, simulator, OnGap::Stop);
    let strategy = std::thread::spawn(move || runner.run(&mut inbox));

    // Each connection to the exchange gets its own copy of the sender.
    let (sender, events) = mpsc::channel();
    std::thread::spawn(move || {
        let (bitcoin, time_ns) = (InstrumentId::new(0, 0), 1_798_156_800_000_000_000);
        sender.send(LiveEvent::trade(bitcoin, time_ns, 95_000 * SCALE, SCALE as u64 / 10, None))
    });

    // Runs until every sender is gone, and shows the state once a second.
    let feed = Feed::new(hub, FeedSettings::default());
    let report = feed.run(&events, Duration::from_secs(1), |feed| {
        println!("{:?} {:?}", feed.report(), feed.hub().status().collect::<Vec<_>>());
    });

    strategy.join().unwrap()?;
    println!("{report:?}\n{:?}", recorder.finish()?);
    Ok(())
}
```

## What an exchange connection must do

- Send every message as a `LiveEvent`. Order does not matter, and neither do
  repeats, for example from two connections that carry the same instrument.
- Send the first price of each candle as `LiveEvent::open`. Market orders set to
  fill at the next open need it. Without it they never fill.
- Send `LiveEvent::gap` for each instrument that was on a lost connection.

## The hold time

Messages from many streams overtake each other. The feed therefore holds every
event for 250 ms, then sends them on in the order a backtest would use.
Strategies see each price that much later. Choose a shorter time with
`FeedSettings::hold` if your connection is quick. What arrives after the hold is
still recorded, but strategies no longer get it.

## When something goes wrong

| Problem | What happens |
|---|---|
| A trade arrives too late | It is recorded and counted. Strategies do not see it |
| A candle arrives too late | It is recorded. Strategies are told there is a gap |
| A candle arrives twice | Strategies see it once |
| A message is wrong: no price, an unknown instrument, or a time more than a minute ahead | It is refused and counted. Other instruments are not affected |
| The connection reports a gap | A strategy stops, unless it was started with `OnGap::Continue` |
| A strategy is too slow and its queue fills | Only that strategy is disconnected. It ends with `FellBehind` |
| A strategy stops or crashes | The feed, recorder and other strategies continue |
| The recorder is too slow | Events are left out of the log and counted. Strategies are not delayed |
| The disk refuses writes | The recorder keeps about 800,000 events in memory and tries again every second, in a new log. Anything beyond that is counted as lost |
| This program crashes | The log is complete up to about its last moments. The next start converts it |
| The power fails | About the last second can be lost, more if the disk is slow to write |
| Two recorders are given the same folder | The second one refuses to start |

`Feed::report`, `Hub::status` and `Recorder::status` give the counts while
everything is running.

## Recordings

```text
recordings/2026-12-25_001.log.zst                                 every event, compressed
recordings/parquet/2026-12-25_001/Binance/candles_1m/BTCUSDT/2026-12.parquet
recordings/parquet/2026-12-25_001/Binance/ticks/BTCUSDT/2026-12-25.parquet
```

The recorder writes a log first because a Parquet file cannot be read until it
is closed, so a crash would lose all of it. When a UTC day ends, or the feed
does, the log is converted to Parquet. It is then replaced by a compressed copy,
once the two have been compared. Compressed logs are never deleted, so remove
old ones yourself.

A market's folder, here `Binance`, works as `data.folder` in `backtest.toml`. It
has the same [structure](../market_data/README.md) as all other data. The app needs every
instrument to have every minute. The converter picks the period and instruments
that keep the most candles, and the report lists the instruments it left out and
which minutes they miss. To add missing candles, put them in another log and
join the two. The order of the logs does not matter:

```text
cargo run --release --bin convert_logs -- OUTPUT_FOLDER FIRST.log.zst SECOND.log
```

Only one-minute candles can be converted.

## Sending events to another program later

The hub only knows the `Outlet` trait, whose `offer` takes one event and must
return at once. The queue is one implementation. A socket would be another, and
the 80-byte log record is a ready message for it. Strategies would not change.

## Speed

Made-up data on the development PC (Windows 11): 800 instruments on 8
connections, four strategies with two averages and a look-back of 50, the
recorder, and all 800 candles closing together every second. Each row ran for 60
seconds. Run it with `cargo run --release --example live_speed -- FOLDER`.

| Trades a second | Late, refused or lost | Delay, middle | 99% within | Slowest |
|---:|---:|---:|---:|---:|
| 10,000 | 0 | 253 ms | 258 ms | 299 ms |
| 50,000 | 0 | 252 ms | 254 ms | 300 ms |
| 100,000 | 0 | 252 ms | 254 ms | 300 ms |

The delay is the 250 ms hold plus the time to reach the strategy. It has run for
minutes, not days.

20 million trades of 800 instruments, about half an hour at 10,000 a second, took
8 seconds to record and 13 to convert, with a peak of 109 MiB of memory. The
1,600 MB log became 189 MB of Parquet and a 516 MB compressed log. A log takes 80
bytes per event until it is compressed, so 10,000 trades a second need about
69 GB of free space for a full day.
