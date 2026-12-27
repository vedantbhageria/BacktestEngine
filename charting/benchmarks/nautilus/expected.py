"""Works out the trades independently, to check what each engine reports.

python expected.py    needs numpy and pyarrow

AmiBroker's memory cache fits 97 of the 100 instruments. It holds prices as 32-bit
numbers and 0.05 units as 0.05004883, so it has its own row. It also reports each
profit in whole cents, which moves its total by about 22. Nautilus fills an order at the close of the candle that caused it,
which is the next open, and so also trades on signals from the last candle.
"""
import numpy as np
import pyarrow.parquet as pq

from common import CASH, FAST, SLOW, SOURCE, symbols


def candles(names):
    return [np.stack([pq.ParquetFile(SOURCE / f"{name}.parquet").read([column]).column(0).to_numpy() / 1e8 for name in names], axis=1)
            for column in ("open", "close")]


def simulate(opens, closes, kind, quantity, last_candle=False):
    opens, closes = opens.astype(kind), closes.astype(kind)
    a, b, one = kind(2 / (FAST + 1)), kind(2 / (SLOW + 1)), kind(1)
    fast, slow = closes[0], closes[0]
    count = closes.shape[1]
    was_above, was_below, held = (np.zeros(count, bool) for _ in range(3))
    cash, fees, signals, fills = np.full(count, 0.0), 0.0, 0, 0
    for row in range(len(closes)):
        fast = a * closes[row] + (one - a) * fast
        slow = b * closes[row] + (one - b) * slow
        above, below = fast > slow, fast < slow
        up, down = above & ~was_above, below & ~was_below
        was_above, was_below = above, below
        if row < SLOW - 1 or not (up | down).any():
            continue
        signals += int((up | down).sum())
        if row + 1 == len(closes) and not last_candle:
            break
        price = (opens[row + 1] if row + 1 < len(closes) else closes[row]).astype(float) * quantity
        buy, sell = up & ~held, down & held
        cash += np.where(sell, price, 0) - np.where(buy, price, 0)
        fees += float(price[buy | sell].sum()) * 0.001
        fills += int(buy.sum() + sell.sum())
        held = (held | buy) & ~sell
    equity = CASH + float((cash + np.where(held, closes[-1].astype(float) * quantity, 0)).sum()) - fees
    return dict(signals=signals, orders=fills, open=int(held.sum()), fees=round(fees, 6), equity=round(equity, 6))


def main():
    for count, engines in ((1, "all"), (97, "AmiBroker"), (100, "all")):
        opens, closes = candles(symbols(count))
        if engines == "all":
            print(count, "this engine", simulate(opens, closes, np.float64, 0.05))
            print(count, "Nautilus   ", simulate(opens, closes, np.float64, 0.05, last_candle=True))
        if count != 100:
            print(count, "AmiBroker  ", simulate(opens, closes, np.float32, 0.05004883))


if __name__ == "__main__":
    main()
