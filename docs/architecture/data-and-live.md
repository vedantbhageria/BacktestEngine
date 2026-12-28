# Data files, tick replay and live data

Crates `market_data`, `tick_replay` and `live_data`. System map: [README.md](README.md).

## Files on disk

```text
data/                          git-ignored
  crypto/                      one market = one folder (data.folder)
    candles_1m/SYMBOL/YYYY-MM.parquet
    ticks/SYMBOL/YYYY-MM-DD.parquet
  runs/                        saved runs, see app.md
LIVE_FOLDER/                   chosen by the caller of Recorder::start
  recorder.lock
  YYYY-MM-DD_NNN.log           being written
  YYYY-MM-DD_NNN.log.zst       finished and converted
  parquet/YYYY-MM-DD_NNN/MARKET/candles_1m/... and ticks/...
```

On the owner's machine `data/crypto` holds synthetic candles: 100 instruments, 2026-09 to 2026-12, 131,040 minutes each. It has no tick files.

A converted recording has the same layout below `MARKET`, so `data.folder` can point at it. Each log becomes its own folder; nothing joins the folders of several days automatically. `convert` accepts several logs at once for that.

## Market data crate

```mermaid
flowchart TB
  subgraph crate["market_data"]
    kind["lib.rs: Kind Candles or Ticks<br/>folder, file, period, instruments"]
    table["table.rs: Table, the only writer"]
    candles["candles.rs: write, Source, Stream"]
    ticks["ticks.rs: Writer, Reader"]
    import["bin import_candles"]
  end
  candles --> table
  ticks --> table
  candles --> kind
  ticks --> kind
  import --> candles
  app["charting data_manager.rs, replay.rs"] --> candles
  app --> kind
  tr["tick_replay"] --> ticks
  conv["live_data convert.rs"] --> candles
  conv --> ticks
  gen["benchmarks/generate_crypto_minutes.py"] -. "writes the same candle layout" .-> disk[(files)]
  candles --> disk
  ticks --> disk
```

| | Candles | Trades |
|---|---|---|
| File covers | one UTC month | one UTC day |
| Columns | `timestamp_offset_ms` u32, `open`, `high`, `low`, `close` i64, `volume` u64 | `offset_us` u32, `trade_price` i64, `trade_qty` u64, `aggressor` i8 |
| Row groups | one per file | new one at 1,000,000 rows or when the offset no longer fits 32 bits |
| Time | base in the notes plus offset, opening time | base in the notes plus offset |
| Notes | `row_group_bases_ms`, `symbol`, `source`, `bar_interval_ms`, `timestamp_convention`, `price_scale`, `volume_scale`, `volume_unit` | `row_group_bases_us`, `symbol`, `source`, `price_scale`, `qty_scale` |
| Rules | every minute present, none repeated, names match the content | sorted by time; equal times keep file order |

- Numbers are multiplied by `SCALE` (100,000,000). Aggressor: 0 unknown, 1 buy, -1 sell. `Reader` does not read that column yet, so replayed trades have no aggressor.
- `Table` compresses with ZSTD level 1, turns dictionaries off, uses DELTA_BINARY_PACKED and never replaces an existing file.
- `Kind::instruments` lists a market folder. `Kind::period` gives the time range a file name stands for; the readers check it against the content.

### Reading candles

`Source::open(files, bounds)` reads the footers of the needed months and refuses missing or repeated minutes. It keeps the footers and each file's change time.

| Call | Use |
|---|---|
| `stream(start, end)` then `next_chunk` | the replay: exactly `CHUNK` (2048) candles at a time, fewer only at the end |
| `page(start, end)` | chart pages |
| `close(row)` | value of a holding |
| `files()` | names and change times, used for saved runs |

If a file changed since opening, reading fails with "Candle file changed. Run the backtest again". `Bar::timestamp_ns` is opening time plus one minute.

`candles::bounds(start, end)` turns two dates into whole UTC days, both included; blank means open on that side.

## Tick replay

```mermaid
flowchart LR
  f["files per instrument"] --> d["thread tick-prefetch<br/>one batch ahead per instrument"]
  d -- "one reply channel per instrument" --> c["cursor per instrument"]
  c --> h["BinaryHeap by time, then slot"]
  h --> t["Iterator of Tick"]
  t --> p["publish: whole timestamps into blocks"]
  p --> q["block queue, fill_trades"]
  q --> e["engine on another thread"]
```

- Reading the last trade of a batch asks for the next batch, so memory stays bounded. One shared thread decodes for all instruments.
- Equal times: lower slot first, then file order. Slots follow the order of the input list, all in market 0.
- `publish(ticks, width, producer, tx)` returns `Counts { events, timestamps }`. More than `width` events at one time is `BatchCapacity`, before anything of that time is published.
- After any error the run must be discarded.
- The app does not use it. Its own end-to-end user is `tick_replay/examples/compare.rs`.

## Live data

```mermaid
flowchart LR
  subgraph conns["any number of connection threads, not written yet"]
    c1["connection"]
    c2["connection"]
  end
  subgraph ft["feed thread"]
    feed["Feed: check, hold, sort"]
    hub["Hub: number, hand out"]
  end
  subgraph s1["strategy thread, one each"]
    i1["Inbox"] --> r1["StrategyRunner<br/>indicators, engine, simulator"]
  end
  subgraph rec["thread live-recorder"]
    i2["Inbox"] --> w["Writer: append to the log"]
  end
  subgraph conv["thread live-converter"]
    cv["convert, then compress"]
  end
  c1 -- "mpsc LiveEvent" --> feed
  c2 --> feed
  feed --> hub
  hub -- "WhenFull Disconnect" --> i1
  hub -- "WhenFull Skip, also late events" --> i2
  w -- "finished log" --> cv
  cv --> pq[("Parquet")]
```

### Event

`LiveEvent { sequence, instrument, start_ns, time_ns, more, body }`. Connections make events with `open`, `candle`, `trade` or `gap`; the hub sets `sequence` and `more`. `more` is true while further events of the same moment follow.

| `Body` | Valid when |
|---|---|
| `Open { price }` | start equals time, price above 0 |
| `Candle { open, high, low, close, volume }` | start before time, prices above 0 and consistent |
| `Trade { price, quantity, aggressor }` | start equals time, whole microseconds, price above 0 |
| `Gap` | start not after time: the connection lost this stretch |

### Feed: putting events in order

```mermaid
flowchart TB
  a["receive(event)"] --> v{"Hub::valid?"}
  v -- no --> r["refused, counted"]
  v -- yes --> h{"more than max_ahead (60 s) in the future?"}
  h -- yes --> r
  h -- no --> l{"older than the last sent time?"}
  l -- yes --> late["publish_late: to the recorder;<br/>strategies get a Gap if it is a candle they miss"]
  l -- no --> q["held for hold (250 ms) after arrival"]
  q --> s["released by time, then Gap, Candle, Open, Trade,<br/>then start, market, slot, arrival"]
  s --> d{"candle or opening price already sent?"}
  d -- yes --> rp["publish_repeated: recorder only"]
  d -- no --> p["Hub::publish: one moment of one kind"]
```

This is the order a replay uses: at one moment candles close before the next ones open. A late **trade** reaches only the recorder; strategies are not told, but `missed` in their `ConnectionStatus` counts it. `Feed::run` serves until every sender is gone, then sends what it still holds.

### Hub: one slow receiver never delays another

```mermaid
stateDiagram-v2
  [*] --> Connected
  Connected --> Connected : event taken
  Connected --> Connected : full, Skip: event counted as missed
  Connected --> FellBehind : full, Disconnect
  Connected --> Closed : receiver gone
  FellBehind --> [*]
  Closed --> [*]
```

| `WhenFull` | Used by | Effect |
|---|---|---|
| `Disconnect` | `Hub::strategy` | a strategy must not miss prices silently, so it is cut off; `Inbox::receive` returns what is queued, then `End::FellBehind` |
| `Skip` | `Hub::recorder` | the recorder sees the hole in the sequence and counts `lost` |
| `Wait` | replays and tests only | blocks the hub |

Other receivers can implement `Outlet`; `offer` must return at once.

### Strategy runner

`StrategyRunner::run` collects events until `more` is false, fills one batch and calls `process_with_simulator`, so live and backtest share all code after the producer. It uses no block queue.

- `OnGap::Stop` ends with `LiveError::Gap`; `OnGap::Continue` counts `gaps_passed` and goes on with indicators that skip the hole.
- Candles of different lengths that end together are refused with `TimestampMismatch`.
- Orders are still simulated. Nothing sends them anywhere.

### Recorder

```mermaid
stateDiagram-v2
  [*] --> Writing : Recorder start, lock taken, leftovers queued for conversion
  Writing --> Writing : write at 64 KiB or when idle, sync each second
  Writing --> Rotating : first event of the next UTC day
  Rotating --> Writing
  Writing --> Retrying : disk error, log closed
  Retrying --> Writing : after 1 s, in a new log
  Retrying --> Losing : 64 MiB waiting
  Losing --> Writing : disk works again
  Writing --> Finished : feed ended
  Finished --> [*] : last log converted and compressed
```

- `recorder.lock` keeps a second recorder out of the folder.
- Midnight itself belongs to the day that ends. Late events stay in the current log.
- `RecorderStatus { saved, lost, waiting, write_errors, last_error }` can be read while running. `Recorder::finish` returns `Recording { logs, status, parquet, compress_errors }`.
- After a power loss at most about the last second is gone. After a crash of the program, what was handed to the system stays.
- An unconverted log is tried again at the next start. A log is compressed only when its conversion exists, or when conversion is off; the copy is compared byte for byte before the original is deleted.

Log format: `BTELIVE1`, header length as u32, JSON header with session and the instruments of each market, then records of 80 bytes, little endian:

| Bytes | Content |
|---|---|
| 0 | kind, 1 to 4 |
| 1 | aggressor: 0 none, 1 buy, 2 sell |
| 2 | `more` |
| 4 to 12 | market, slot |
| 12 to 16 | FNV-1a checksum |
| 16 to 40 | sequence, start, time |
| 40 to 80 | four prices, amount |

`LogReader` stops at the first damaged record and reports `ignored_bytes`.

### Conversion

`convert(logs, output)` writes to `output.partial` and renames it when complete. An existing `output` is refused.

- Logs are sorted by session and first sequence. Holes in the sequence give `lost_events`.
- The app needs every instrument of a market to cover the same minutes. `best_period` picks the period and instruments that keep the most candles. `Report` lists `left_out`, `missing_minutes`, `unused_candles`, `silent`, `gaps`.
- Identical repeated candles are fine. Two different ones for a minute, or a candle that is not exactly one whole minute, exclude that instrument.
- Late trades are sorted into place. Opening prices are not stored; a replay takes them from the candles.
- At most 256 MiB is buffered; less memory only gives smaller row groups.

By hand: `cargo run --release --manifest-path live_data/Cargo.toml --bin convert_logs -- OUTPUT_FOLDER LOG...`

### Tested limits

`live_data/examples/live_speed.rs` with 800 instruments, 8 connections and 4 strategies: 100,000 trades a second, none lost, median delay about 252 ms, which is the hold time. All live data so far was made up; no exchange was ever connected.

Column details: [market_data/README.md](../../market_data/README.md). Live guide: [live_data/README.md](../../live_data/README.md).
