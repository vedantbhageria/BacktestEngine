"""BTE-12: check the standalone engine against the former gateway stack.

python standalone.py OLD_SERVER OLD_GATEWAY NEW_SERVER [--pairs N]

OLD_SERVER and OLD_GATEWAY are built from commit 551e1b0. Strategy results and
decoded chart values are compared once. Timing trials then alternate between
the stacks, with fresh processes each time.
"""
import concurrent.futures as futures
import ctypes
import ctypes.wintypes as wt
import hashlib
import io
import json
import http.client
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse

import pyarrow as pa

ROOT = Path(__file__).resolve().parents[1]
# Only the old engine is told the folder. It needs the former layout, one file per instrument.
DATA = ROOT / "desktop/data/crypto_1m_2026-09-21_to_2026-12-21"
RUNS = [
    {"symbol": "BTCUSDT", "fast": 20, "slow": 50, "lots": 50},
    {"symbol": "ALL", "fast": 20, "slow": 50, "lots": 50},
    {"symbol": "ALL", "fast": 5, "slow": 13, "lots": 100000},  # partial fills and rejected orders
    {"symbol": "ALL", "fast": 12, "slow": 26, "lots": 50, "start_date": "2026-10-03", "end_date": "2026-11-17"},
    {"symbol": "ETHUSDT", "fast": 1, "slow": 2, "lots": 1000000, "start_date": "2026-12-20"},
    {"symbol": "ALL", "fast": 20, "slow": 50, "lots": 50, "summary_only": "true"},
]


class Client:
    """One keep-alive connection, as a browser would use."""

    def __init__(self, address):
        self.connection = http.client.HTTPConnection(address, timeout=125)

    def call(self, path, query=None, run=False):
        target = path + ("?" + urllib.parse.urlencode(query) if query else "")
        started = time.perf_counter()
        self.connection.request("POST" if run else "GET", target, headers={"X-Backtest-Request": "run"} if run else {})
        response = self.connection.getresponse()
        data = response.read()
        elapsed = (time.perf_counter() - started) * 1000
        if response.status != 200:
            raise RuntimeError(f"{response.status}: {data.decode()}")
        return elapsed, data


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class MemoryCounters(ctypes.Structure):
    _fields_ = [("cb", wt.DWORD), ("faults", wt.DWORD)] + [(name, ctypes.c_size_t) for name in (
        "peak_working_set", "working_set", "a", "b", "c", "d", "pagefile", "peak_pagefile")]


def peak_mib(process):
    counters = MemoryCounters(cb=ctypes.sizeof(MemoryCounters))
    ctypes.windll.psapi.GetProcessMemoryInfo(wt.HANDLE(int(process._handle)), ctypes.byref(counters), counters.cb)
    return counters.peak_working_set / 1048576


def start(kind, binaries, directory):
    address = f"127.0.0.1:{free_port()}"
    log = open(directory / "log.txt", "w")
    if kind == "old":
        sock, arrow = directory / "b.sock", directory / "arrow"
        arrow.mkdir()
        engine = subprocess.Popen([binaries[0], DATA, sock, arrow], stdout=log, stderr=log)
        while not sock.exists():
            time.sleep(.01)
        gateway = subprocess.Popen([binaries[1], "-listen", address, "-socket", sock, "-transfer-dir", arrow,
                                    "-web", ROOT / "web"], stdout=log, stderr=log)
        return address, [engine, gateway], log
    engine = subprocess.Popen([binaries[2], ROOT.parent / "backtest.toml", "--set", f'app.listen="{address}"',
                               "--set", "data.runs_folder="], stdout=log, stderr=log)
    return address, [engine], log


def digest(data):
    table = pa.ipc.open_file(io.BytesIO(data)).read_all()
    meta = json.loads(table.schema.metadata[b"chart"])
    meta.pop("run_id")
    for fill in meta["fills"] + meta.get("overview", {}).get("recent_fills", []):
        fill.pop("candle", None)  # the old version does not send it
    hasher = hashlib.sha256(json.dumps(meta, sort_keys=True).encode())
    for column in table.columns:
        # Compare exact bits, including which indicator values are missing.
        hasher.update(str(column.type).encode() + bytes(column.is_valid().to_numpy(zero_copy_only=False)))
        hasher.update(column.to_numpy(zero_copy_only=False).tobytes())
    return hasher.hexdigest()


def quantile(values, q):
    return sorted(values)[int(q * (len(values) - 1))]


class Stack:
    """A running engine, with its gateway for the old stack."""

    def __init__(self, kind, binaries):
        self.kind, self.binaries = kind, binaries

    def __enter__(self):
        self.folder = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        launched = time.perf_counter()
        self.address, self.processes, self.log = start(self.kind, self.binaries, Path(self.folder.name))
        self.client = Client(self.address)
        while True:
            try:
                self.symbols = json.loads(self.client.call("/api/symbols")[1])
                break
            except OSError:
                self.client = Client(self.address)
                time.sleep(.005)
        self.ready_ms = (time.perf_counter() - launched) * 1000
        return self

    def __exit__(self, *_):
        for process in reversed(self.processes):
            process.terminate()
            process.wait()
        self.log.close()
        self.folder.cleanup()


def results(kind, binaries):
    checks = {}
    with Stack(kind, binaries) as stack:
        call = stack.client.call
        checks["symbols"] = stack.symbols
        for index, query in enumerate(RUNS):
            result = json.loads(call("/api/backtest", query, True)[1])
            checks[f"run{index}"] = {key: result[key] for key in ("summary", "positions", "symbols", "total_bars",
                "first_open_ms", "last_open_ms", "quantity", "slippage_percent", "fast", "slow")}
            if not result["run_id"]:
                continue
            names, rows = result["symbols"], result["total_bars"] // result["instrument_count"]
            for symbol in sorted({names[0], names[-1], names[len(names) // 2]}):
                for offset, count, days in [(0, 1024, 0), (rows // 2, 1024, 0), (max(0, rows - 1500), 1500, 7), (0, rows, 91)]:
                    page = call("/api/chart", {"run_id": result["run_id"], "symbol": symbol, "offset": offset, "rows": count, "days": days})[1]
                    checks[f"run{index}/{symbol}/{offset}/{count}/{days}"] = digest(page)
    return checks


def timing(kind, binaries):
    with Stack(kind, binaries) as stack:
        call, symbols = stack.client.call, stack.symbols
        row = {"stack": kind, "ready_ms": stack.ready_ms}
        elapsed, data = call("/api/backtest", RUNS[1], True)
        run = json.loads(data)
        row["full_run_ms"], row["compute_ms"] = elapsed, run["compute_ms"]
        chart = {"run_id": run["run_id"], "rows": 1024, "days": 0}
        page = lambda i: call("/api/chart", {**chart, "symbol": symbols[i % 100], "offset": 1024 * (i % 120)})[0]
        pages = [page(i) for i in range(400)]
        row["page_p50_ms"], row["page_p95_ms"] = quantile(pages, .5), quantile(pages, .95)
        row["history_p50_ms"] = quantile([call("/api/chart", {**chart, "symbol": symbol, "rows": 131072})[0] for symbol in symbols[:12]], .5)
        row["symbols_p50_ms"] = quantile([call("/api/symbols")[0] for _ in range(400)], .5)
        with futures.ThreadPoolExecutor(2) as pool:
            began = time.perf_counter()
            jobs = [pool.submit(Client(stack.address).call, "/api/backtest", {**RUNS[5], "fast": fast}, True) for fast in (11, 17)]
            busy = []
            while not all(job.done() for job in jobs):
                busy.append(page(len(busy)))
            row["two_runs_ms"] = (time.perf_counter() - began) * 1000
        row["busy_page_p50_ms"], row["busy_page_p95_ms"] = quantile(busy, .5), quantile(busy, .95)
        row["peak_mib"] = sum(peak_mib(process) for process in stack.processes)
        return row


def main():
    binaries = [str(Path(path).resolve()) for path in sys.argv[1:4]]
    pairs = int(sys.argv[sys.argv.index("--pairs") + 1]) if "--pairs" in sys.argv else 4
    old, new = results("old", binaries), results("new", binaries)
    different = [key for key in old | new if old.get(key) != new.get(key)]
    assert not different, f"Results differ: {different}"
    print(f"{len(old)} result checks match", flush=True)
    rows = []
    for pair in range(pairs):
        for kind in ("old", "new") if pair % 2 == 0 else ("new", "old"):
            rows.append(timing(kind, binaries))
            print(json.dumps(rows[-1]), flush=True)
    names = [name for name in rows[0] if name != "stack"]
    medians = {kind: {name: round(statistics.median(row[name] for row in rows if row["stack"] == kind), 3)
                      for name in names} for kind in ("old", "new")}
    for name in names:
        print(f"{name:20} {medians['old'][name]:10.2f} {medians['new'][name]:10.2f}")
    report = {"matching_checks": len(old), "medians": medians, "trials": rows}
    Path(__file__).with_name("standalone-windows.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
