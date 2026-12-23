"""Compare epoch timestamps with microsecond offsets on real Parquet row groups."""

import argparse
import ctypes as ct
import gc
import hashlib
import json
from pathlib import Path
from statistics import median
import subprocess
import sys
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


SECOND_US = 1_000_000
UINT32_MAX = 2**32 - 1
VARIANTS = ("epoch64", "convert32", "stored32")
SOURCE_COLUMNS = ("timestamp", "trade_price", "trade_qty")


def prepare(source, output):
    """Build equivalent trade-only Parquet files with identical row group boundaries."""
    output.mkdir(parents=True, exist_ok=True)
    epoch_path = output / "epoch64.parquet"
    offset_path = output / "stored32.parquet"
    if epoch_path.exists() or offset_path.exists():
        raise FileExistsError("Benchmark files already exist; use a new output directory")

    original = pq.ParquetFile(source)
    bases = []
    for index in range(original.num_row_groups):
        stats = original.metadata.row_group(index).column(0).statistics
        minimum_us = stats.min_raw * 1000  # Source timestamps are milliseconds.
        bases.append(minimum_us // SECOND_US * SECOND_US)

    payload_fields = [original.schema_arrow.field(name) for name in SOURCE_COLUMNS[1:]]
    epoch_schema = pa.schema([pa.field("timestamp_us", pa.timestamp("us", tz="UTC"), False),
                              *payload_fields], metadata={b"symbol": b"BTCUSDT"})
    offset_schema = pa.schema([pa.field("offset_us", pa.uint32(), False), *payload_fields],
                               metadata={b"symbol": b"BTCUSDT", b"row_group_bases_us":
                                         json.dumps(bases).encode()})
    with pq.ParquetWriter(epoch_path, epoch_schema, compression="zstd", compression_level=1,
                          use_dictionary=False, column_encoding={"timestamp_us": "DELTA_BINARY_PACKED",
                                                                "trade_price": "DELTA_BINARY_PACKED"}) as epoch, \
         pq.ParquetWriter(offset_path, offset_schema, compression="zstd", compression_level=1,
                          use_dictionary=False, column_encoding={"offset_us": "DELTA_BINARY_PACKED",
                                                                "trade_price": "DELTA_BINARY_PACKED"}) as offset:
        for index, base in enumerate(bases):
            table = original.read_row_group(index, columns=SOURCE_COLUMNS)
            timestamp = pc.cast(array_from_column(table.column(0)), pa.timestamp("us", tz="UTC"))
            absolute = pc.cast(timestamp, pa.int64())
            relative = pc.cast(pc.subtract(absolute, pa.scalar(base, pa.int64())), pa.uint32())
            prices = array_from_column(table.column(1))
            quantities = array_from_column(table.column(2))
            epoch.write_table(pa.Table.from_arrays([timestamp, prices, quantities], schema=epoch_schema),
                              row_group_size=table.num_rows)
            offset.write_table(pa.Table.from_arrays([relative, prices, quantities], schema=offset_schema),
                               row_group_size=table.num_rows)
    original.close()
    for path in (epoch_path, offset_path):
        with pq.ParquetFile(path) as file:
            print(f"Prepared {path.name}: {file.metadata.num_rows:,} rows, "
                  f"{file.num_row_groups} row groups, {path.stat().st_size:,} bytes", flush=True)


def array_from_column(column):
    return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()


def address(array):
    return array.buffers()[1].address + array.offset * (array.type.bit_width // 8)


def native_library(path):
    library = ct.CDLL(str(path.resolve()))
    pointer, count = ct.c_void_p, ct.c_size_t
    library.convert_offsets.argtypes = [pointer, pointer, count, ct.c_int64]
    library.convert_offsets.restype = None
    for suffix, time_type in (("64", ct.c_int64), ("32", ct.c_uint32)):
        count_func = getattr(library, f"count{suffix}")
        count_func.argtypes = [pointer, count, time_type, time_type]
        count_func.restype = ct.c_uint64
        volume_func = getattr(library, f"volume{suffix}")
        volume_func.argtypes = [pointer, pointer, count, time_type, time_type]
        volume_func.restype = ct.c_uint64
        candle_func = getattr(library, f"candles{suffix}")
        candle_func.argtypes = [pointer, pointer, pointer, count,
                                ct.c_int64 if suffix == "64" else ct.c_size_t, pointer]
        candle_func.restype = None
    return library


def memory_stats():
    values = {}
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(("VmRSS:", "VmHWM:")):
            label, value = line.split(":", 1)
            values[label] = int(value.split()[0]) * 1024
    return values


def load(path, variant, library):
    groups = []
    started = perf_counter()
    with pq.ParquetFile(path) as file:
        bases = json.loads(file.schema_arrow.metadata[b"row_group_bases_us"]) if variant == "stored32" else None
        if bases is not None and len(bases) != file.num_row_groups:
            raise ValueError("Base timestamp count does not match row groups")
        for index in range(file.num_row_groups):
            table = file.read_row_group(index, use_threads=True)
            timestamps = array_from_column(table.column(0))
            price = array_from_column(table.column(1))
            quantity = array_from_column(table.column(2))
            if variant == "stored32":
                base = bases[index]
                first = base + timestamps[0].as_py()
                last = base + timestamps[-1].as_py()
            else:
                epoch = timestamps.view(pa.int64())
                first, last = epoch[0].as_py(), epoch[-1].as_py()
                base = first // SECOND_US * SECOND_US
                if variant == "convert32":
                    if last - base > UINT32_MAX:
                        raise ValueError("Row group exceeds 32-bit microsecond range")
                    offsets = np.empty(len(epoch), dtype=np.uint32)
                    library.convert_offsets(address(epoch), offsets.ctypes.data, len(epoch), base)
                    timestamps = pa.array(offsets)
                del epoch
            groups.append((base, first, last, timestamps, price, quantity))
            del table, timestamps, price, quantity
    seconds = perf_counter() - started
    return groups, seconds


def run_worker(directory, variant, libpath, repeats):
    library = native_library(libpath)
    baseline = memory_stats()["VmRSS"]
    path = directory / ("stored32.parquet" if variant == "stored32" else "epoch64.parquet")
    groups, loading_seconds = load(path, variant, library)
    gc.collect()
    pa.default_memory_pool().release_unused()
    resident = memory_stats()
    rows = sum(len(group[3]) for group in groups)
    timestamp_bytes = sum(group[3].nbytes for group in groups)
    payload_bytes = sum(group[4].nbytes + group[5].nbytes for group in groups)
    base_bytes = 8 * len(groups) if variant != "epoch64" else 0

    day_base = groups[0][1] // SECOND_US * SECOND_US
    candle_count = (groups[-1][2] - day_base) // SECOND_US + 1
    compact = variant != "epoch64"
    count_function = getattr(library, "count32" if compact else "count64")
    volume_function = getattr(library, "volume32" if compact else "volume64")
    candle_function = getattr(library, "candles32" if compact else "candles64")

    descriptors = []
    for base, first, last, timestamps, price, quantity in groups:
        # Query the same middle half of every row group, with a bound converted once per group.
        lower = first + (last - first) // 4
        upper = first + 3 * (last - first) // 4
        if compact:
            lower -= base
            upper -= base
        candle_base = (base - day_base) // SECOND_US if compact else day_base
        descriptors.append((address(timestamps), address(price), address(quantity),
                            len(timestamps), lower, upper, candle_base))

    count_samples, volume_samples, candle_samples = [], [], []
    for _ in range(repeats):
        started = perf_counter()
        count_result = sum(count_function(t, n, low, high) for t, p, q, n, low, high, _ in descriptors)
        count_samples.append(perf_counter() - started)
        started = perf_counter()
        volume_result = sum(volume_function(t, q, n, low, high) for t, p, q, n, low, high, _ in descriptors)
        volume_samples.append(perf_counter() - started)
        candles = np.zeros((candle_count, 6), dtype=np.uint64)
        started = perf_counter()
        for t, p, q, n, _, _, base in descriptors:
            candle_function(t, p, q, n, base, candles.ctypes.data)
        candle_samples.append(perf_counter() - started)

    assert int(candles[:, 5].sum()) == rows
    result = {
        "variant": variant, "rows": rows, "row_groups": len(groups), "file_bytes": path.stat().st_size,
        "timestamp_bytes": timestamp_bytes, "base_bytes": base_bytes,
        "column_bytes": timestamp_bytes + payload_bytes + base_bytes,
        "load_seconds": loading_seconds, "rss_bytes": resident["VmRSS"],
        "rss_increase_bytes": resident["VmRSS"] - baseline, "peak_rss_bytes": resident["VmHWM"],
        "count_seconds": median(count_samples), "volume_seconds": median(volume_samples),
        "candles_seconds": median(candle_samples), "count_result": count_result,
        "volume_result": volume_result, "candle_hash": hashlib.sha256(candles.tobytes()).hexdigest(),
    }
    print(json.dumps(result), flush=True)


def benchmark(args):
    results = []
    for run in range(args.runs):
        order = VARIANTS[run % len(VARIANTS):] + VARIANTS[:run % len(VARIANTS)]
        for variant in order:
            command = [sys.executable, __file__, "--output", str(args.output), "--library", str(args.library),
                       "--worker", variant, "--repeats", str(args.repeats)]
            completed = subprocess.run(command, check=True, text=True, capture_output=True)
            result = json.loads(completed.stdout)
            results.append(result)
            print(f"Run {run + 1}, {variant}: load {result['load_seconds']:.3f}s, "
                  f"RSS +{result['rss_increase_bytes'] / 1e6:.1f} MB, count {result['count_seconds']*1000:.1f}ms, "
                  f"volume {result['volume_seconds']*1000:.1f}ms, candles {result['candles_seconds']*1000:.1f}ms", flush=True)
    for key in ("rows", "row_groups", "count_result", "volume_result", "candle_hash"):
        if len({run[key] for run in results}) != 1:
            raise AssertionError(f"Benchmark outputs disagree: {key}")

    summary = {variant: {key: median([run[key] for run in results if run["variant"] == variant])
                         for key in ("file_bytes", "timestamp_bytes", "base_bytes", "column_bytes", "load_seconds",
                                     "rss_increase_bytes", "peak_rss_bytes", "count_seconds", "volume_seconds",
                                     "candles_seconds")} for variant in VARIANTS}
    report = {"rows": results[0]["rows"], "row_groups": results[0]["row_groups"], "summary": summary,
              "runs": results, "method": "ZSTD level 1; delta-packed timestamp/price; OS page cache uncontrolled; "
              "fresh process per load; compiled single-threaded execution kernels"}
    report_path = args.output / "results.json"
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(summary, indent=2), flush=True)
    print(f"All checks passed; {report_path}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--worker", choices=VARIANTS)
    args = parser.parse_args()
    if args.worker:
        run_worker(args.output, args.worker, args.library, args.repeats)
    else:
        if args.source:
            prepare(args.source, args.output)
        benchmark(args)


if __name__ == "__main__":
    main()
