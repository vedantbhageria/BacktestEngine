"""Writes the candles as text files that AmiBroker can import.

Run it from the folder above, with a Python that has pyarrow:

    python -m amibroker.store
"""
from concurrent.futures import ThreadPoolExecutor
import json

import numpy as np
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as parquet

from common import CANDLES, SOURCE, symbols

START, ROWS = np.datetime64("2026-09-21T00:00"), 131_040


def main():
    CANDLES.mkdir(parents=True, exist_ok=True)
    times = np.datetime_as_string(START + np.arange(ROWS), unit="m")
    dates = pa.array([text[:10].replace("-", "") for text in times])
    clocks = pa.array([text[11:16] + ":00" for text in times])

    def write(name):
        file = parquet.ParquetFile(SOURCE / f"{name}.parquet")
        bases = json.loads(file.schema_arrow.metadata[b"row_group_bases_ms"])
        if file.metadata.num_rows != ROWS or bases[0] != START.astype("datetime64[ms]").astype(int):
            raise ValueError(f"{name} does not cover the expected minutes")
        prices = [pa.array(file.read([column]).column(0).to_numpy() / 1e8)
                  for column in ("open", "high", "low", "close", "volume")]
        table = pa.table([pa.array([name] * ROWS), dates, clocks, *prices], names=list("abcdefgh"))
        csv.write_csv(table, CANDLES / f"{name}.csv", csv.WriteOptions(include_header=False, quoting_style="none"))

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(write, symbols()))


if __name__ == "__main__":
    main()
