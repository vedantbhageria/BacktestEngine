"""BTE-14: compares this engine with NautilusTrader and AmiBroker on the same candles, without charts.

python compare.py --engine EXE [--python EXE] [--rust EXE] [--amibroker FOLDER] OUTPUT CASE...

A CASE is ENGINE:INSTRUMENTS:RUNS:TRIALS, such as ours:100:3:5. The engines are ours,
stream and loaded (NautilusTrader in Python), rust-stream and rust-loaded (its Rust
engine) and amibroker. Each trial starts one process with a cold file cache and gives it
RUNS runs, then starts a second process for a single run with a warm cache.
Trials of the cases alternate. A fifth part, :cold, leaves out the warm process,
for cases that take many minutes. Windows only.
"""
import argparse
import ctypes
import ctypes.wintypes as wt
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from amibroker.session import session as amibroker
from common import BENCHMARKS, CANDLES, CATALOG, RUST_CATALOG, SOURCE

HERE = Path(__file__).resolve().parent
kernel = ctypes.WinDLL("kernel32", use_last_error=True)
kernel.CreateFileW.restype = wt.HANDLE
NO_BUFFERING, SHARE_ALL, OPEN_EXISTING = 0x20000000, 7, 3
INVALID = wt.HANDLE(-1).value
# Every candle opens at the previous close, so with no spread or slippage our
# fill at the next open has the same price as a Nautilus fill at the close.
SETTINGS = {"sandbox.execution.spread_percent": 0.0, "sandbox.execution.slippage_percent": 0.0,
            "sandbox.execution.volume_participation_percent": 100.0}


class Memory(ctypes.Structure):
    _fields_ = [("cb", wt.DWORD), ("faults", wt.DWORD)] + [(name, ctypes.c_size_t) for name in (
        "peak_working_set", "working_set", "a", "b", "c", "d", "private", "peak_private")]


class DiskPerformance(ctypes.Structure):
    _fields_ = [("read", ctypes.c_longlong), ("written", ctypes.c_longlong), ("rest", ctypes.c_byte * 72)]


def disk_read():
    """Bytes read from physical disk 0 since it started, by every program."""
    disk = kernel.CreateFileW(r"\\.\PhysicalDrive0", 0, 3, None, OPEN_EXISTING, 0, None)
    counters, size = DiskPerformance(), wt.DWORD()
    done = kernel.DeviceIoControl(wt.HANDLE(disk), 0x70020, None, 0, ctypes.byref(counters),
                                  ctypes.sizeof(counters), ctypes.byref(size), None)
    if not done:
        raise ctypes.WinError(ctypes.get_last_error())
    kernel.CloseHandle(wt.HANDLE(disk))
    return counters.read


def evict(folders):
    """Opening a file without buffering makes Windows drop its cached pages."""
    count = 0
    for folder in folders:
        for path in [folder] if folder.is_file() else folder.rglob("*"):
            if path.is_file():
                handle = kernel.CreateFileW(str(path), 0x80000000, SHARE_ALL, None, OPEN_EXISTING, NO_BUFFERING, None)
                if handle != INVALID:
                    kernel.CloseHandle(wt.HANDLE(handle))
                    count += 1
    return count


def usage(handle):
    """Totals of a process. Windows keeps them after it ends, while the handle is open."""
    handle, memory = wt.HANDLE(handle), Memory(cb=ctypes.sizeof(Memory))
    ctypes.windll.psapi.GetProcessMemoryInfo(handle, ctypes.byref(memory), memory.cb)
    times = [ctypes.c_ulonglong() for _ in range(4)]
    kernel.GetProcessTimes(handle, *map(ctypes.byref, times))
    return {"cpu_ms": (times[2].value + times[3].value) / 10_000, "peak_working_set_mib": memory.peak_working_set / 1048576,
            "peak_private_mib": memory.peak_private / 1048576}


def speed_check():
    """Milliseconds for a fixed loop, to show when the computer itself runs slower."""
    started, total = time.perf_counter(), 0
    for number in range(3_000_000):
        total += number
    return (time.perf_counter() - started) * 1000


def python_command(python):
    # Start the real interpreter directly. The one in a virtual environment only
    # launches it, which would hide its memory and CPU use.
    base = subprocess.check_output([python, "-c", "import sys; print(sys._base_executable)"], text=True).strip()
    return [base, HERE / "nautilus_run.py"], {**os.environ, "__PYVENV_LAUNCHER__": str(python)}


def nautilus(command, environment, runs):
    def session():
        disk, started, results = disk_read(), time.perf_counter(), []
        with subprocess.Popen(command, env=environment,
                              stdout=subprocess.PIPE, text=True) as process:
            before, ready = started, 0
            for line in process.stdout:
                now, event = time.perf_counter(), json.loads(line)
                if event["kind"] == "ready":
                    ready = (now - started) * 1000
                if event["kind"] != "run":
                    continue
                # From the previous result, so a repeat includes its own preparation.
                results.append({"ms": (now - before) * 1000, "disk_mib": (disk_read() - disk) / 1048576, **usage(int(process._handle)),
                                "fills": event["fills"], "orders": event["orders"], "signals": event["signals"],
                                "open": event["open"], "equity": event["equity"], "fees": event["fees"]})
                before, disk = time.perf_counter(), disk_read()
            process.wait()
            if process.returncode or len(results) != runs:
                raise RuntimeError(f"{command[0]} exited with {process.returncode}")
        return {"ready_ms": ready, "runs": results}
    return session


def ours(engine, count, runs):
    if count not in (1, 100):
        raise ValueError("This engine runs one instrument or all of them")
    symbol = "BTCUSDT" if count == 1 else "ALL"

    def session():
        options = ['app.listen="127.0.0.1:0"', *(f"{name}={value}" for name, value in SETTINGS.items())]
        command = [engine, BENCHMARKS.parents[1] / "backtest.toml"] + [part for option in options for part in ("--set", option)]
        disk, started, results = disk_read(), time.perf_counter(), []
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        try:
            address = process.stdout.readline().rpartition("http://")[2].strip(" /\n")
            if not address:
                raise RuntimeError("The engine did not start")
            client = http.client.HTTPConnection(address, timeout=300)
            before, ready = started, (time.perf_counter() - started) * 1000
            for _ in range(runs):
                client.request("POST", f"/api/backtest?symbol={symbol}&summary_only=true", headers={"X-Backtest-Request": "run"})
                response = client.getresponse()
                body = json.loads(response.read())
                now = time.perf_counter()
                if response.status != 200:
                    raise RuntimeError(body)
                total = body["summary"]
                results.append({"ms": (now - before) * 1000, "disk_mib": (disk_read() - disk) / 1048576, **usage(int(process._handle)),
                                "fills": total["fills"], "orders": total["orders"], "signals": total["signals"],
                                "open": total["open_positions"], "equity": total["final_equity"], "fees": total["fees"]})
                before, disk = time.perf_counter(), disk_read()
        finally:
            process.kill()
            process.wait()
        return {"ready_ms": ready, "runs": results}
    return session


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--engine", "--python", "--rust", "--amibroker", "output"):
        parser.add_argument(name, type=lambda text: Path(text).resolve())
    parser.add_argument("cases", nargs="+")
    options = parser.parse_args()
    output = options.output
    # Keep the computer awake for as long as this program runs.
    kernel.SetThreadExecutionState(0x80000001)

    def make(kind, count, runs):
        if kind == "ours":
            return ours(options.engine, count, runs)
        if kind == "amibroker":
            return lambda: amibroker(CANDLES, count, runs, usage, disk_read)
        if kind.startswith("rust-"):
            return nautilus([options.rust, kind[5:], SOURCE, RUST_CATALOG, str(count), str(runs)], None, runs)
        command, environment = python_command(options.python)
        return nautilus([*command, kind, str(count), str(runs)], environment, runs)

    def files(kind):
        if kind == "ours":
            return [SOURCE, options.engine]
        if kind == "amibroker":
            return [CANDLES, *options.amibroker.glob("*.exe"), *options.amibroker.glob("*.dll"), options.amibroker / "Plugins"]
        if kind.startswith("rust-"):
            return [RUST_CATALOG, options.rust]
        base = Path(subprocess.check_output([options.python, "-c", "import sys; print(sys.base_prefix)"], text=True).strip())
        return [CATALOG, options.python.parents[1] / "Lib/site-packages", base / "DLLs", *base.glob("*.dll"),
                # Python's own library, without the packages installed for other projects.
                *(path for path in (base / "Lib").iterdir() if path.name != "site-packages")]

    cases = []
    for text in options.cases:
        kind, count, runs, trials, *only = text.split(":")
        sessions = [("cold", make(kind, int(count), int(runs)))] + ([] if only else [("warm", make(kind, int(count), 1))])
        cases.append((f"{kind}:{count}", files(kind), sessions, int(trials)))
    records = json.loads(output.read_text())["records"] if output.exists() else []
    for trial in range(max(case[3] for case in cases)):
        for name, programs, sessions, trials in cases if trial % 2 == 0 else cases[::-1]:
            if trial >= trials:
                continue
            evicted = evict(programs)
            for cache, session in sessions:
                record = {"case": name, "trial": trial, "cache": cache, "evicted_files": evicted,
                          "speed_check_ms": speed_check(), **session()}
                records.append(record)
                output.write_text(json.dumps({"settings": SETTINGS, "records": records}, indent=1))
                print(record["case"], trial, cache, f"check {record['speed_check_ms']:.0f} ready {record['ready_ms']:.0f}", " | ".join(
                    f"{run['ms']:,.0f} ms cpu {run['cpu_ms']:,.0f} ws {run['peak_working_set_mib']:,.0f} priv {run['peak_private_mib']:,.0f} "
                    f"disk {run['disk_mib']:,.0f} fills {run['fills']} eq {run['equity']:.4f}" for run in record["runs"]), flush=True)


if __name__ == "__main__":
    main()
