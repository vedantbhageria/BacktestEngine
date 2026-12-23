"""Create deterministic synthetic BTCUSDT millisecond data and benchmark Parquet reads."""

import argparse
from pathlib import Path
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


ROWS_PER_DAY = 86_400_000
START_MS = 1_767_225_600_000  # 2026-01-01 00:00:00 UTC
SCHEMA = pa.schema(
    [
        pa.field("timestamp", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("trade_price", pa.int64(), nullable=False),
        pa.field("trade_qty", pa.uint64(), nullable=False),
        pa.field("bid_price", pa.int64(), nullable=False),
        pa.field("bid_qty", pa.uint64(), nullable=False),
        pa.field("ask_price", pa.int64(), nullable=False),
        pa.field("ask_qty", pa.uint64(), nullable=False),
        pa.field("buyer_is_maker", pa.bool_(), nullable=False),
    ],
    metadata={
        "symbol": "BTCUSDT",
        "source": "synthetic; one simulated trade and best bid/ask per millisecond",
        "price_scale": "100",
        "qty_scale": "100000000",
    },
)


def generate_batches(rows, batch_size):
    rng = np.random.default_rng(20260101)
    previous_mid = 9_500_000  # 95,000 USDT in cents, synthetic starting price

    for offset in range(0, rows, batch_size):
        count = min(batch_size, rows - offset)
        timestamps = np.arange(START_MS + offset, START_MS + offset + count, dtype=np.int64)
        moves = rng.integers(-3, 4, count, dtype=np.int32)
        mid = previous_mid + np.cumsum(moves, dtype=np.int64)
        previous_mid = int(mid[-1])
        spread = rng.integers(1, 5, count, dtype=np.int64)
        bid = mid - spread // 2
        ask = bid + spread
        buyer_is_maker = rng.random(count) < 0.5
        trade = np.where(buyer_is_maker, bid, ask)
        trade_qty = np.maximum(1, rng.lognormal(11.5, 1.3, count)).astype(np.uint64)
        bid_qty = np.maximum(1, rng.lognormal(15.0, 0.8, count)).astype(np.uint64)
        ask_qty = np.maximum(1, rng.lognormal(15.0, 0.8, count)).astype(np.uint64)

        columns = [timestamps, trade, trade_qty, bid, bid_qty, ask, ask_qty, buyer_is_maker]
        arrays = [pa.array(column, type=field.type) for column, field in zip(columns, SCHEMA)]
        yield pa.RecordBatch.from_arrays(arrays, schema=SCHEMA)


def write_variants(output, rows, row_group_size, codecs):
    paths = {codec: output / f"BTCUSDT_2026-01-01_1ms_{codec}.parquet" for codec in codecs}
    for path in paths.values():
        if path.exists():
            raise FileExistsError(f"Refusing to overwrite existing benchmark data: {path}")

    elapsed = dict.fromkeys(codecs, 0.0)
    writers = {}
    try:
        for codec in codecs:
            writers[codec] = pq.ParquetWriter(
                paths[codec],
                SCHEMA,
                compression=codec,
                compression_level=1 if codec == "zstd" else None,
                use_dictionary=False,
                column_encoding={
                    name: "DELTA_BINARY_PACKED"
                    for name in ("timestamp", "trade_price", "bid_price", "ask_price")
                },
            )

        written = 0
        for batch in generate_batches(rows, row_group_size):
            for codec, writer in writers.items():
                started = perf_counter()
                writer.write_batch(batch, row_group_size=row_group_size)
                elapsed[codec] += perf_counter() - started
            written += batch.num_rows
            if written % (row_group_size * 10) == 0 or written == rows:
                print(f"Generated {written:,}/{rows:,} rows", flush=True)
    finally:
        for codec, writer in writers.items():
            started = perf_counter()
            writer.close()
            elapsed[codec] += perf_counter() - started

    for codec, path in paths.items():
        print(f"WRITE {codec}: {path.stat().st_size:,} bytes, {elapsed[codec]:.3f} s", flush=True)
    return paths


def scan(path, columns, batch_size, expected_rows):
    started = perf_counter()
    count = 0
    first = last = None
    with pq.ParquetFile(path) as parquet_file:
        for batch in parquet_file.iter_batches(batch_size=batch_size, columns=columns, use_threads=True):
            timestamps = batch.column(0).cast(pa.int64())
            if first is None:
                first = timestamps[0].as_py()
            last = timestamps[-1].as_py()
            count += batch.num_rows
    assert count == expected_rows, (path, count)
    assert first == START_MS and last == START_MS + expected_rows - 1
    return perf_counter() - started


def benchmark(paths, rows, row_group_size, repeats):
    print("READ (OS page cache uncontrolled; full decode in batches)", flush=True)
    workloads = {
        "all_columns": SCHEMA.names,
        "trades_only": ["timestamp", "trade_price", "trade_qty"],
    }
    for workload, columns in workloads.items():
        timings = {codec: [] for codec in paths}
        codecs = list(paths)
        for run in range(repeats):
            ordered_codecs = codecs[run % len(codecs):] + codecs[:run % len(codecs)]
            for codec in ordered_codecs:
                seconds = scan(paths[codec], columns, row_group_size, rows)
                timings[codec].append(seconds)
                print(f"READ {workload} {codec} pass={run + 1}: {seconds:.3f} s, "
                      f"{rows / seconds / 1e6:.2f} M rows/s", flush=True)
        for codec, samples in timings.items():
            median = float(np.median(samples))
            print(f"MEDIAN {workload} {codec}: {median:.3f} s, "
                  f"{rows / median / 1e6:.2f} M rows/s", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=ROWS_PER_DAY)
    parser.add_argument("--row-group-size", type=int, default=1_000_000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--codecs", nargs="+", choices=("zstd", "snappy", "none"),
                        default=["zstd", "snappy", "none"])
    args = parser.parse_args()
    if not 0 < args.rows <= ROWS_PER_DAY or args.row_group_size <= 0 or args.repeats <= 0:
        parser.error("Provide positive sizes/repeats and at most one day's rows")
    if len(args.codecs) != len(set(args.codecs)):
        parser.error("Provide each codec once")
    args.output.mkdir(parents=True, exist_ok=True)
    paths = write_variants(args.output, args.rows, args.row_group_size, args.codecs)
    benchmark(paths, args.rows, args.row_group_size, args.repeats)


if __name__ == "__main__":
    main()
