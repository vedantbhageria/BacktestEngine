"""Stores the candle dataset as a NautilusTrader catalog, its native format.

Run with the Python that has nautilus_trader:  python store.py
"""
import shutil
import sys
import time

import pyarrow.parquet as pq
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.enums import CurrencyType
from nautilus_trader.model.identifiers import InstrumentId, Symbol
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency, Price, Quantity
from nautilus_trader.persistence.catalog import ParquetDataCatalog

from common import CATALOG, FEE, SOURCE, SPEC, emit, symbols

MINUTE_NS = 60_000_000_000


def instrument(symbol):
    base = Currency(symbol.removesuffix("USDT"), 8, 0, symbol, CurrencyType.CRYPTO)
    return CurrencyPair(
        instrument_id=InstrumentId.from_str(symbol + ".BINANCE"), raw_symbol=Symbol(symbol),
        base_currency=base, quote_currency=USDT, price_precision=8, size_precision=8,
        price_increment=Price.from_str("0.00000001"), size_increment=Quantity.from_str("0.00000001"),
        ts_event=0, ts_init=0, maker_fee=FEE, taker_fee=FEE,
    )


def bars(symbol):
    """The source holds integers scaled by 1e8. Nautilus holds integers scaled by 1e9."""
    file = pq.ParquetFile(SOURCE / f"{symbol}.parquet")
    kind = BarType.from_str(f"{symbol}.BINANCE-{SPEC}-EXTERNAL")
    first = int(file.schema_arrow.metadata[b"row_group_bases_ms"].decode().strip("[]").split(",")[0]) * 1_000_000
    columns = [(file.read([name]).column(0).to_numpy().astype(object) * 10).tolist()
               for name in ("open", "high", "low", "close", "volume")]
    # Both engines stamp a candle with its closing time.
    return [Bar.from_raw(kind, o, h, l, c, 8, v, 8, first + (row + 1) * MINUTE_NS, first + (row + 1) * MINUTE_NS)
            for row, (o, h, l, c, v) in enumerate(zip(*columns))]


def main():
    if CATALOG.exists():
        sys.exit(f"{CATALOG} already exists. Delete it to store the data again.")
    try:
        catalog, writing, total = ParquetDataCatalog(CATALOG), 0.0, 0
        for symbol in symbols():
            data = bars(symbol)
            started = time.perf_counter()
            catalog.write_data([instrument(symbol)])
            catalog.write_data(data)
            writing += time.perf_counter() - started
            total += len(data)
    except BaseException:
        shutil.rmtree(CATALOG, ignore_errors=True)  # only what this run created
        raise
    size = sum(path.stat().st_size for path in CATALOG.rglob("*") if path.is_file())
    emit("stored", bars=total, write_seconds=writing, mib=size / 1048576)


if __name__ == "__main__":
    main()
