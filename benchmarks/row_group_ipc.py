"""Prototype one native Parquet row group per Arrow IPC record batch."""

import argparse
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


OHLCV = ["open", "high", "low", "close", "volume"]


def write_ohlcv_stream(path, sink):
    """Send each regular OHLCV row group with its own self-contained time header.

    Existing synthetic files contain explicit offsets. Validate that they form
    a regular grid before omitting that array from the outgoing record batch.
    The receiver reconstructs timestamps from the per-batch metadata.
    """
    headers = []
    with pq.ParquetFile(path) as parquet:
        metadata = parquet.schema_arrow.metadata
        bases = json.loads(metadata[b"row_group_bases_ms"])
        interval = int(metadata[b"bar_interval_ms"])
        if len(bases) != parquet.num_row_groups or interval <= 0:
            raise ValueError("Invalid time metadata for native row groups")

        schema = pa.schema([parquet.schema_arrow.field(name) for name in OHLCV])
        with pa.ipc.new_stream(sink, schema) as writer:
            for index, base in enumerate(bases):
                group = parquet.read_row_group(index, columns=["timestamp_offset_ms", *OHLCV])
                row_count = parquet.metadata.row_group(index).num_rows
                if group.num_rows != row_count:
                    raise ValueError("Decoded row count differs from native Parquet row group")
                offsets = group["timestamp_offset_ms"].to_numpy()
                expected = np.arange(row_count, dtype=np.uint64) * interval
                if not np.array_equal(offsets, expected):
                    raise ValueError("Cannot encode irregular timestamps as an implicit grid")

                # Preserve the native row-group boundary even if the decoder returns chunks.
                columns = group.select(OHLCV).combine_chunks()
                batch = pa.RecordBatch.from_arrays([column.chunk(0) for column in columns.columns], schema=schema)
                header = {
                    b"symbol": metadata[b"symbol"],
                    b"data_kind": b"ohlcv",
                    b"timestamp_encoding": b"implicit_regular",
                    b"base_timestamp_ms": str(base).encode(),
                    b"interval_ms": str(interval).encode(),
                    b"row_count": str(row_count).encode(),
                    b"row_group": str(index).encode(),
                    b"price_scale": metadata[b"price_scale"],
                    b"volume_scale": metadata[b"volume_scale"],
                }
                writer.write_batch(batch, custom_metadata=header)
                headers.append(header)
    return headers


def verify(path):
    sink = pa.BufferOutputStream()
    sent_headers = write_ohlcv_stream(path, sink)
    stream = sink.getvalue()
    rows = 0
    blocks = 0
    with pa.ipc.open_stream(stream) as reader:
        for batch, received_metadata in reader.iter_batches_with_custom_metadata():
            if blocks >= len(sent_headers):
                raise AssertionError("Unexpected extra IPC block")
            expected = sent_headers[blocks]
            if dict(received_metadata.items()) != expected:
                raise AssertionError("Per-block header did not survive IPC serialization")
            if batch.num_rows != int(expected[b"row_count"]) or batch.schema.names != OHLCV:
                raise AssertionError("IPC record batch does not match the native row group")
            rows += batch.num_rows
            blocks += 1
    if blocks != len(sent_headers):
        raise AssertionError("Missing row groups after IPC transfer")
    return blocks, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    args = parser.parse_args()
    paths = sorted(args.dataset.glob("*.parquet")) if args.dataset.is_dir() else [args.dataset]
    if not paths:
        parser.error("No Parquet inputs found")
    counts = [verify(path) for path in paths]
    print(f"Verified IPC round trip for {len(paths)} files, {sum(count[0] for count in counts):,} "
          f"native row groups and {sum(count[1] for count in counts):,} rows")


if __name__ == "__main__":
    main()
