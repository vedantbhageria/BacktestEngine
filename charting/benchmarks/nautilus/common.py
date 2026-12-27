"""Shared names for the comparison with NautilusTrader and AmiBroker."""
import json
from decimal import Decimal
from pathlib import Path

BENCHMARKS = Path(__file__).resolve().parents[1]
SOURCE = BENCHMARKS.parent / "desktop/data/crypto_1m_2026-09-21_to_2026-12-21"
CATALOG = BENCHMARKS / "nautilus-data/catalog"
RUST_CATALOG = BENCHMARKS / "nautilus-data/rust-catalog"
CANDLES = BENCHMARKS / "nautilus-data/amibroker"
SPEC = "1-MINUTE-LAST"
FAST, SLOW, QUANTITY, CASH, FEE = 20, 50, "0.05000000", 100_000, Decimal("0.001")


def symbols(count=100):
    """BTCUSDT alone, or the first `count` instruments in name order."""
    names = sorted(path.stem for path in SOURCE.glob("*.parquet"))
    return ["BTCUSDT"] if count == 1 else names[:count]


def emit(kind, **values):
    print(json.dumps({"kind": kind, **values}), flush=True)
