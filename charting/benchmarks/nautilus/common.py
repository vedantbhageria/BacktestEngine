"""Shared names for the comparison with NautilusTrader and AmiBroker."""
import json
from decimal import Decimal
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

BENCHMARKS = Path(__file__).resolve().parents[1]
SOURCE = BENCHMARKS.parents[1] / "data/crypto/candles_1m"
CATALOG = BENCHMARKS / "nautilus-data/catalog"
RUST_CATALOG = BENCHMARKS / "nautilus-data/rust-catalog"
CANDLES = BENCHMARKS / "nautilus-data/amibroker"
SPEC = "1-MINUTE-LAST"
FAST, SLOW, QUANTITY, CASH, FEE = 20, 50, "0.05000000", 100_000, Decimal("0.001")


def symbols(count=100):
    """BTCUSDT alone, or the first `count` instruments in name order."""
    names = sorted(path.name for path in SOURCE.iterdir())
    return ["BTCUSDT"] if count == 1 else names[:count]


def column(symbol, name):
    """A column of an instrument's candles, joined from its monthly files. Values are integers scaled by 1e8."""
    return np.concatenate([pq.ParquetFile(file).read([name]).column(0).to_numpy() for file in months(symbol)])


def months(symbol):
    return sorted((SOURCE / symbol).glob("*.parquet"))


def first_ms(symbol):
    """When the first candle opened."""
    return json.loads(pq.ParquetFile(months(symbol)[0]).schema_arrow.metadata[b"row_group_bases_ms"])[0]


def emit(kind, **values):
    print(json.dumps({"kind": kind, **values}), flush=True)
