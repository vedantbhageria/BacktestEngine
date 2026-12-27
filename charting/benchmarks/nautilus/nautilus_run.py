"""Runs the EMA crossover in NautilusTrader, once or several times in one process.

python nautilus_run.py stream|loaded INSTRUMENTS RUNS

stream  reads the catalog in chunks through BacktestNode, for data larger than memory
loaded  keeps every candle in memory and resets the engine between runs
"""
import time

STARTED = time.perf_counter()

import sys
from decimal import Decimal

from nautilus_trader.backtest.config import (
    BacktestDataConfig, BacktestEngineConfig, BacktestRunConfig, BacktestVenueConfig,
)
from nautilus_trader.backtest.engine import BacktestEngine
from nautilus_trader.backtest.node import BacktestNode
from nautilus_trader.config import CacheConfig, LoggingConfig, StrategyConfig
from nautilus_trader.indicators import ExponentialMovingAverage
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.enums import AccountType, OmsType, OrderSide
from nautilus_trader.model.identifiers import InstrumentId, Venue
from nautilus_trader.model.objects import Money, Quantity
from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.trading.strategy import Strategy

from common import CASH, CATALOG, FAST, QUANTITY, SLOW, SPEC, emit, symbols

VENUE = Venue("BINANCE")
CHUNK = 100_000


class CrossoverConfig(StrategyConfig, frozen=True):
    instrument_id: InstrumentId
    bar_type: BarType


class Crossover(Strategy):
    """Buys when the fast average crosses above the slow one and sells the position when it crosses below."""

    def __init__(self, config):
        super().__init__(config)
        self.fast = ExponentialMovingAverage(FAST)
        self.slow = ExponentialMovingAverage(SLOW)
        self.quantity = Quantity.from_str(QUANTITY)
        self.above = self.below = False
        self.signals = 0

    def on_start(self):
        self.register_indicator_for_bars(self.config.bar_type, self.fast)
        self.register_indicator_for_bars(self.config.bar_type, self.slow)
        self.subscribe_bars(self.config.bar_type)

    def on_bar(self, bar):
        fast, slow = self.fast.value, self.slow.value
        above, below = fast > slow, fast < slow
        up, down = above and not self.above, below and not self.below
        self.above, self.below = above, below
        # A cross needs the previous candle on the other side, or level with it.
        if not (up or down) or not self.slow.initialized:
            return
        self.signals += 1
        instrument_id = self.config.instrument_id
        if up:
            if self.portfolio.is_flat(instrument_id):
                self.submit_order(self.order_factory.market(instrument_id, OrderSide.BUY, self.quantity))
        elif self.portfolio.is_net_long(instrument_id):
            for position in self.cache.positions_open(instrument_id=instrument_id, strategy_id=self.id):
                self.close_position(position)

    def on_reset(self):
        self.fast.reset()
        self.slow.reset()
        self.above = self.below = False
        self.signals = 0


def strategies(names):
    return [Crossover(CrossoverConfig(
        strategy_id=f"EMA-{name}", order_id_tag=name, instrument_id=InstrumentId.from_str(name + ".BINANCE"),
        bar_type=BarType.from_str(f"{name}.BINANCE-{SPEC}-EXTERNAL"))) for name in names]


def engine_config():
    return BacktestEngineConfig(logging=LoggingConfig(bypass_logging=True), run_analysis=False,
                                cache=CacheConfig(drop_instruments_on_reset=False))


def outcome(engine, running):
    account = engine.cache.account_for_venue(VENUE)
    cash = account.balance_total(USDT).as_decimal()
    held = Decimal(0)
    for position in engine.cache.positions_open():
        last = engine.cache.bar(BarType.from_str(f"{position.instrument_id}-{SPEC}-EXTERNAL"))
        held += position.quantity.as_decimal() * last.close.as_decimal()
    orders = engine.cache.orders()
    return {"signals": sum(strategy.signals for strategy in running), "orders": len(orders),
            "fills": sum(order.event_count and len(order.trade_ids) for order in orders),
            "open": len(engine.cache.positions_open()), "equity": float(cash + held),
            "fees": float(sum(fee.as_decimal() for order in orders for fee in order.commissions()))}


def stream(names, runs):
    for number in range(1, runs + 1):
        started = time.perf_counter()
        config = BacktestRunConfig(
            engine=engine_config(), chunk_size=CHUNK, raise_exception=True, dispose_on_completion=False,
            venues=[BacktestVenueConfig(name="BINANCE", oms_type="NETTING", account_type="CASH",
                                        starting_balances=[f"{CASH} USDT"])],
            data=[BacktestDataConfig(catalog_path=str(CATALOG), data_cls=Bar,
                                     bar_types=[f"{name}.BINANCE-{SPEC}-EXTERNAL" for name in names])])
        node = BacktestNode([config])
        node.build()
        engine = node.get_engine(config.id)
        running = strategies(names)
        engine.add_strategies(running)
        ready = time.perf_counter()
        node.run()
        ended = time.perf_counter()
        emit("run", number=number, setup_ms=(ready - started) * 1000, run_ms=(ended - started) * 1000,
             **outcome(engine, running))
        node.dispose()


def loaded(names, runs):
    started = time.perf_counter()
    engine = BacktestEngine(engine_config())
    engine.add_venue(VENUE, OmsType.NETTING, AccountType.CASH, [Money(CASH, USDT)])
    catalog = ParquetDataCatalog(CATALOG)
    for instrument in catalog.instruments(instrument_ids=[name + ".BINANCE" for name in names]):
        engine.add_instrument(instrument)
    for name in names:
        engine.add_data(catalog.bars(bar_types=[f"{name}.BINANCE-{SPEC}-EXTERNAL"]), sort=False)
    engine.sort_data()
    running = strategies(names)
    engine.add_strategies(running)
    emit("loaded", ms=(time.perf_counter() - started) * 1000)
    for number in range(1, runs + 1):
        if number > 1:
            started = time.perf_counter()
            engine.reset()
        ready = time.perf_counter()
        engine.run()
        ended = time.perf_counter()
        # The first run includes loading, as it does in the other modes.
        emit("run", number=number, setup_ms=(ready - started) * 1000, run_ms=(ended - started) * 1000,
             **outcome(engine, running))
    engine.dispose()


def main():
    mode, count, runs = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    emit("ready", import_ms=(time.perf_counter() - STARTED) * 1000)
    {"stream": stream, "loaded": loaded}[mode](symbols(count), runs)


if __name__ == "__main__":
    main()
