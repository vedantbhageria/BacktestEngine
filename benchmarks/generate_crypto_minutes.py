"""Generate and verify reproducible synthetic one-minute crypto OHLCV Parquet data.

Writes a market folder as `market_data` describes it: OUTPUT/candles_1m/SYMBOL/2026-09.parquet
"""

import argparse
import calendar
from datetime import date, datetime, time, timezone
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


MINUTE_MS = 60_000
SCALE = 100_000_000
SEED = 20261221
# Instrument labels and entirely simulated initial prices (USDT).
INSTRUMENTS = [
    ("BTC", 95000), ("ETH", 3200), ("SOL", 180), ("BNB", 650), ("XRP", 2.1),
    ("ADA", 0.7), ("DOGE", 0.18), ("TRX", 0.25), ("AVAX", 35), ("DOT", 5),
    ("LINK", 18), ("TON", 5.5), ("LTC", 95), ("BCH", 420), ("XLM", 0.28),
    ("HBAR", 0.15), ("SUI", 3.5), ("NEAR", 4.5), ("ATOM", 6), ("APT", 8),
    ("UNI", 10), ("ETC", 24), ("ICP", 11), ("FIL", 4.2), ("OP", 1.8),
    ("ARB", 0.85), ("INJ", 24), ("AAVE", 240), ("RENDER", 7.5), ("FET", 1.3),
    ("SEI", 0.4), ("TIA", 5.5), ("IMX", 1.4), ("STX", 1.9), ("RUNE", 4),
    ("GRT", 0.2), ("ALGO", 0.24), ("VET", 0.035), ("XTZ", 1), ("EOS", 0.75),
    ("MKR", 1500), ("LDO", 1.8), ("SAND", 0.42), ("MANA", 0.48), ("AXS", 6),
    ("FLOW", 0.65), ("EGLD", 38), ("KAVA", 0.55), ("THETA", 1.9), ("ZIL", 0.019),
    ("NEO", 15), ("IOTA", 0.25), ("XMR", 190), ("ZEC", 42), ("DASH", 31),
    ("COMP", 65), ("SNX", 2.1), ("CRV", 0.8), ("DYDX", 1.5), ("ENJ", 0.18),
    ("CHZ", 0.09), ("BAT", 0.23), ("1INCH", 0.4), ("ZRX", 0.48), ("KSM", 31),
    ("MINA", 0.7), ("CELO", 0.65), ("ROSE", 0.08), ("COTI", 0.13), ("ANKR", 0.037),
    ("SKL", 0.055), ("AUDIO", 0.16), ("GALA", 0.032), ("ENS", 31), ("MASK", 3.1),
    ("LRC", 0.17), ("QTUM", 3.4), ("RVN", 0.026), ("ICX", 0.21), ("ONT", 0.27),
    ("JASMY", 0.025), ("FLUX", 0.65), ("DCR", 17), ("KDA", 0.9), ("BNT", 0.66),
    ("BAL", 2.5), ("YFI", 7200), ("UMA", 2.8), ("SUSHI", 1.2), ("KNC", 0.65),
    ("SFP", 0.73), ("WOO", 0.2), ("GMT", 0.17), ("ILV", 46), ("ACH", 0.025),
    ("AR", 24), ("KMNO", 0.095), ("JUP", 1.1), ("PYTH", 0.4), ("BONK", 0.000025),
]


def months_before(day, months):
    index = day.year * 12 + day.month - 1 - months
    year, month_index = divmod(index, 12)
    month = month_index + 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def epoch_ms(day):
    return calendar.timegm(datetime.combine(day, time.min, tzinfo=timezone.utc).utctimetuple()) * 1000


def month_files(start, end):
    months = []
    left = start
    while left < end:
        if left.month == 12:
            next_month = date(left.year + 1, 1, 1)
        else:
            next_month = date(left.year, left.month + 1, 1)
        right = min(next_month, end)
        months.append({"file": f"{left:%Y-%m}.parquet", "base_ms": epoch_ms(left), "rows": (right - left).days * 1440})
        left = right
    return months


def make_candles(rank, start_price, market_return, seasonal):
    rng = np.random.default_rng(np.random.SeedSequence([SEED, rank]))
    count = len(market_return)
    volatility = 0.00045 + rank * 0.000007
    beta = rng.uniform(0.8, 1.5)
    returns = beta * market_return + volatility * rng.standard_t(7, count)
    close_float = start_price * np.exp(np.cumsum(returns))
    close = np.maximum(1, np.rint(close_float * SCALE)).astype(np.int64)
    opening = np.empty_like(close)
    opening[0] = max(1, round(start_price * SCALE))
    opening[1:] = close[:-1]

    upper = np.maximum(opening, close)
    lower = np.minimum(opening, close)
    high_wick = np.maximum(1, np.ceil(upper * rng.exponential(volatility * 0.6, count))).astype(np.int64)
    low_wick = np.maximum(1, np.ceil(lower * rng.exponential(volatility * 0.6, count))).astype(np.int64)
    high = upper + high_wick
    low = np.maximum(1, lower - low_wick)

    # Each asset has correlated returns, independent noise, and seasonally varying traded volume.
    turnover = 120_000 / (1 + rank / 6) ** 1.35
    turnover *= seasonal * rng.lognormal(0, 0.65, count) * (1 + np.abs(returns) / volatility)
    volume_float = turnover / (close.astype(np.float64) / SCALE) * SCALE
    if not np.all(np.isfinite(volume_float)) or np.max(volume_float) >= 2**64:
        raise OverflowError("Synthetic volume exceeds uint64 storage")
    volume = np.maximum(1, np.rint(volume_float)).astype(np.uint64)
    return opening, high, low, close, volume


def write_month(path, symbol, month, candles):
    metadata = {
        "symbol": symbol,
        "source": "synthetic; no real market data",
        "bar_interval_ms": str(MINUTE_MS),
        "timestamp_convention": "bar open; UTC; epoch_ms = row_group_base_ms + timestamp_offset_ms",
        "row_group_bases_ms": json.dumps([month["base_ms"]]),
        "price_scale": str(SCALE),
        "volume_scale": str(SCALE),
        "volume_unit": "base asset",
    }
    schema = pa.schema(
        [pa.field("timestamp_offset_ms", pa.uint32(), nullable=False),
         *[pa.field(name, pa.int64(), nullable=False) for name in ("open", "high", "low", "close")],
         pa.field("volume", pa.uint64(), nullable=False)],
        metadata={key.encode(): value.encode() for key, value in metadata.items()},
    )
    rows = month["rows"]
    offsets = np.arange(rows, dtype=np.uint32) * np.uint32(MINUTE_MS)
    table = pa.Table.from_arrays([pa.array(column, type=field.type) for column, field in zip([offsets, *candles], schema)], schema=schema)
    pq.write_table(table, path, row_group_size=rows, compression="zstd", compression_level=1, use_dictionary=False,
                   column_encoding="DELTA_BINARY_PACKED")


def write_symbol(folder, symbol, months, candles):
    folder.mkdir(parents=True)
    first = 0
    for month in months:
        write_month(folder / month["file"], symbol, month, [column[first:first + month["rows"]] for column in candles])
        first += month["rows"]


def verify_symbol(folder, symbol, months):
    previous_close = None
    for month in months:
        with pq.ParquetFile(folder / month["file"]) as file:
            assert file.num_row_groups == 1 and file.metadata.num_rows == month["rows"]
            assert file.schema_arrow.metadata[b"symbol"].decode() == symbol
            assert json.loads(file.schema_arrow.metadata[b"row_group_bases_ms"]) == [month["base_ms"]]
            offsets, opening, high, low, close, volume = [column.to_numpy() for column in file.read().columns]
        assert np.array_equal(offsets, np.arange(month["rows"], dtype=np.uint32) * np.uint32(MINUTE_MS))
        assert np.all(opening > 0) and np.all(close > 0) and np.all(low > 0) and np.all(volume > 0)
        assert np.all(high >= np.maximum(opening, close)) and np.all(low <= np.minimum(opening, close))
        assert np.array_equal(opening[1:], close[:-1])
        assert previous_close is None or opening[0] == previous_close
        previous_close = close[-1]
    return {"symbol": symbol, "bytes": sum((folder / month["file"]).stat().st_size for month in months)}


def generate(output, start, end, instruments):
    output.mkdir(parents=True, exist_ok=False)
    months = month_files(start, end)
    rows = sum(month["rows"] for month in months)
    market_rng = np.random.default_rng(SEED)
    market_return = market_rng.standard_t(6, rows) * 0.00038
    seasonal = 1.0 + 0.18 * np.sin((np.arange(rows) % 1440 - 480) * 2 * np.pi / 1440)
    instruments_written = []

    for rank, (asset, initial_price) in enumerate(instruments):
        symbol = f"{asset}USDT"
        candles = make_candles(rank, initial_price, market_return, seasonal)
        folder = output / "candles_1m" / symbol
        write_symbol(folder, symbol, months, candles)
        instruments_written.append(verify_symbol(folder, symbol, months))
        if (rank + 1) % 10 == 0 or rank + 1 == len(instruments):
            print(f"Verified {rank + 1}/{len(instruments)} symbols", flush=True)

    manifest = {
        "source": "synthetic; simulated USDT pairs and prices; no claims about real listings",
        "seed": SEED,
        "start_utc_inclusive": f"{start}T00:00:00Z",
        "end_utc_exclusive": f"{end}T00:00:00Z",
        "interval_ms": MINUTE_MS,
        "symbol_count": len(instruments_written),
        "rows_per_symbol": rows,
        "total_rows": rows * len(instruments_written),
        "encoding": "Parquet, ZSTD level 1, delta-packed columns",
        "time_storage": "uint32 millisecond offsets from the start of each file; one file per UTC month",
        "price_scale": SCALE,
        "volume_scale": SCALE,
        "files_per_symbol": months,
        "total_parquet_bytes": sum(instrument["bytes"] for instrument in instruments_written),
        "instruments": instruments_written,
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Generated and verified {manifest['total_rows']:,} candles across {len(instruments_written)} symbols; "
          f"{manifest['total_parquet_bytes']:,} bytes", flush=True)
    print(f"Manifest: {output / 'manifest.json'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat, default=datetime.now(timezone.utc).date())
    parser.add_argument("--count", type=int, default=100)
    args = parser.parse_args()
    start = args.start or months_before(args.end, 3)
    if not start < args.end or not 0 < args.count <= len(INSTRUMENTS):
        parser.error("Specify a valid date range and instrument count")
    if len(INSTRUMENTS) != 100 or len({asset for asset, _ in INSTRUMENTS}) != 100:
        raise ValueError("Instrument list must contain 100 unique labels")
    generate(args.output, start, args.end, INSTRUMENTS[:args.count])


if __name__ == "__main__":
    main()
