"""Writes the candles as text files that AmiBroker can import.

Run it from the folder above, with a Python that has pyarrow:

    python -m amibroker.store
"""
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pyarrow as pa
import pyarrow.csv as csv

from common import CANDLES, column, first_ms, symbols

START, ROWS = np.datetime64("2026-09-21T00:00"), 131_040


def main():
    CANDLES.mkdir(parents=True, exist_ok=True)
    times = np.datetime_as_string(START + np.arange(ROWS), unit="m")
    dates = pa.array([text[:10].replace("-", "") for text in times])
    clocks = pa.array([text[11:16] + ":00" for text in times])

    def write(name):
        columns = [column(name, kind) / 1e8 for kind in ("open", "high", "low", "close", "volume")]
        if len(columns[0]) != ROWS or first_ms(name) != START.astype("datetime64[ms]").astype(int):
            raise ValueError(f"{name} does not cover the expected minutes")
        table = pa.table([pa.array([name] * ROWS), dates, clocks, *map(pa.array, columns)], names=list("abcdefgh"))
        csv.write_csv(table, CANDLES / f"{name}.csv", csv.WriteOptions(include_header=False, quoting_style="none"))

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(write, symbols()))


if __name__ == "__main__":
    main()
