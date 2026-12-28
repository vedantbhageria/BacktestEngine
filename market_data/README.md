# Market data files

Every candle and tick on disk is a Parquet file in one folder structure. This
crate knows the paths and the formats, and does all the writing and reading for
the app, the tick replay and the live recorder.

```text
data/crypto/                                a market: the folder that data.folder names
    candles_1m/BTCUSDT/2026-09.parquet      one-minute candles, one file per UTC month
    ticks/BTCUSDT/2026-12-25.parquet        trades, one file per UTC day
data/runs/                                  saved runs of the app
```

- A new month or day is a new file, so older files never change.
- A run opens only the files of the dates it needs.
- The name of a file is checked against the times inside it.
- To add an instrument, add its folder. Delete the folder to remove it.

The app needs every instrument to have every minute of the same period. It
explains which file breaks that.

## Candles

| Column | Type | Meaning |
|---|---|---|
| `timestamp_offset_ms` | uint32 | Opening time, counted from the start noted in the file |
| `open`, `high`, `low`, `close` | int64 | Price × 100,000,000 |
| `volume` | uint64 | Quantity × 100,000,000 |

## Ticks

| Column | Type | Meaning |
|---|---|---|
| `offset_us` | uint32 | Time, counted from the start noted in the file |
| `trade_price` | int64 | Price × 100,000,000 |
| `trade_qty` | uint64 | Quantity × 100,000,000 |
| `aggressor` | int8 | Side that started the trade, if known |

Starting times, the instrument, the source and the scales are in each file's
metadata. Files are compressed with ZSTD. Other programs can read them as they
are:

```python
candles = pandas.read_parquet("data/crypto/candles_1m/BTCUSDT/2026-09.parquet")
```

## Get candles into this structure

| From | Command |
|---|---|
| The former layout, one file per instrument | `cargo run --release --manifest-path market_data/Cargo.toml --bin import_candles -- OLD_FOLDER data/crypto` |
| Made-up data for 100 instruments | `python benchmarks/generate_crypto_minutes.py --help` |
| Live recordings | [Converted by the recorder](../live_data/README.md#recordings) |

`import_candles` reads every copy back and compares it. It does not change the
old files.
