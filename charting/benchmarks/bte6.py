"""BTE-6: compare count-limited and byte-limited chart result storage.

python bte6.py BASELINE_SERVER CANDIDATE_SERVER [--locks BASELINE CANDIDATE]

Each trial starts fresh processes and submits fourteen chartable runs plus two
summary runs, two at a time, while chart readers stay active. --locks adds
one trial for servers patched to print "LOCK <nanoseconds>" to stderr while
holding the result store.
"""
import concurrent.futures as futures
import hashlib
import io
import json
from pathlib import Path
import re
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import pyarrow as pa

from bte1 import build, dataset, gateway, ram, root
from multiplex import request

FULL = ("ALL", "")
MONTH = ("ALL", "2026-11-21")
MIXED = [("BTCUSDT", ""), ("ALL", "2026-12-20"), FULL, FULL, MONTH, "summary", FULL, MONTH, FULL, MONTH,
         ("BTCUSDT", "2026-12-20"), FULL, "summary", MONTH, FULL, MONTH]


def percentile(values, q):
    values = sorted(values)
    return values[int(q * (len(values) - 1))]


def run(base, job, index):
    universe, start = FULL if job == "summary" else job
    query = {"symbol": universe, "fast": 10 + index, "slow": 50, "lots": 50}
    if start:
        query["start_date"] = start
    if job == "summary":
        query["summary_only"] = "true"
    result = json.loads(request(base, "/api/backtest", query, True)[1])
    assert bool(result["run_id"]) == (job != "summary")
    return result


def page(base, run_id, symbol, days=30):
    query = {"run_id": run_id, "symbol": symbol, "offset": 0, "rows": 1024, "days": days}
    elapsed, data, _ = request(base, "/api/chart", query)
    return elapsed, data


def digest(data):
    """Hash decoded values and metadata, leaving out the unique run ID."""
    table = pa.ipc.open_file(io.BytesIO(data)).read_all()
    meta = json.loads(table.schema.metadata[b"chart"])
    meta.pop("run_id")
    values = json.dumps([table.to_pydict(), meta], sort_keys=True)
    return hashlib.sha256(values.encode()).hexdigest()


def trial(server, label, jobs):
    with tempfile.TemporaryDirectory(dir=build) as directory:
        d = Path(directory)
        sock, arrow = d / "b.sock", d / "arrow"
        arrow.mkdir()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            addr = "127.0.0.1:" + str(listener.getsockname()[1])
        base = "http://" + addr
        errors = open(d / "stderr", "w+")
        engine = subprocess.Popen([server, dataset, sock, arrow], stdout=subprocess.PIPE, stderr=errors, text=True)
        proxy = None
        try:
            assert "100 instruments" in engine.stdout.readline()
            proxy = subprocess.Popen([gateway, "-listen", addr, "-socket", sock, "-transfer-dir", arrow,
                                      "-web", root / "web"], stderr=subprocess.DEVNULL)
            for _ in range(100):
                try:
                    symbols = json.loads(request(base, "/api/symbols")[1])
                    break
                except OSError:
                    time.sleep(.05)
            stop = threading.Event()
            latest, latency, expired = [], [], [0]

            def read(worker):
                step = worker
                while not stop.is_set():
                    if latest:
                        run_id, names = latest[-1]
                        try:
                            latency.append(page(base, run_id, names[step % len(names)])[0])
                        except urllib.error.HTTPError as error:
                            assert "expired" in error.read().decode()
                            expired[0] += 1
                    step += 7
                    time.sleep(.02)

            def slow_reader():
                while not stop.is_set():
                    if latest:
                        run_id, names = latest[-1]
                        query = urllib.parse.urlencode({"run_id": run_id, "symbol": names[0], "days": 91})
                        try:
                            with urllib.request.urlopen(base + "/api/chart?" + query, timeout=125) as response:
                                while response.read(262144) and not stop.is_set():
                                    time.sleep(.05)
                        except urllib.error.HTTPError as error:
                            assert "expired" in error.read().decode()
                    time.sleep(.02)

            readers = [threading.Thread(target=read, args=(i,)) for i in range(3)]
            readers.append(threading.Thread(target=slow_reader))
            for reader in readers:
                reader.start()

            def submit(item):
                index, job = item
                result = run(base, job, index)
                if job != "summary":
                    latest.append((result["run_id"], result["symbols"]))
                return index, result

            started = time.perf_counter()
            try:
                with futures.ThreadPoolExecutor(2) as pool:
                    results = [r for _, r in sorted(pool.map(submit, enumerate(jobs)), key=lambda item: item[0])]
            finally:
                wall = (time.perf_counter() - started) * 1000
                stop.set()
                for reader in readers:
                    reader.join()
            time.sleep(.3)
            end, peak = ram(engine.pid)
            alive, values = 0, []
            for result in results:
                if not result["run_id"]:
                    continue
                try:
                    values.append(digest(page(base, result["run_id"], result["symbols"][-1])[1]))
                    alive += 1
                except urllib.error.HTTPError as error:
                    assert "expired" in error.read().decode()
                    values.append(None)
            errors.flush()
            log = (d / "stderr").read_text()
            usage = re.findall(r"Chart results: (\d+) runs, ([\d.]+) of (\d+) MiB reserved, (\d+) evicted", log)
            locks = [int(value) / 1e6 for value in re.findall(r"LOCK (\d+)", log)]
            row = {"server": label, "wall_ms": wall, "end_mib": end, "peak_mib": peak, "alive": alive,
                   "chart_count": len(latency), "chart_p50_ms": percentile(latency, .5),
                   "chart_p95_ms": percentile(latency, .95), "expired_reads": expired[0],
                   "compute_ms": statistics.median(r["compute_ms"] for r in results)}
            if usage:
                row["max_reserved_mib"] = max(float(u[1]) for u in usage)
                row["budget_mib"], row["evicted"] = int(usage[-1][2]), int(usage[-1][3])
            if locks:
                row["lock_max_ms"], row["lock_median_ms"] = max(locks), statistics.median(locks)
            print(json.dumps(row), flush=True)
            checks = [(r["summary"], r["positions"], r["total_bars"]) for r in results]
            return row, checks, values
        finally:
            for process in (proxy, engine):
                if process:
                    process.terminate()
                    process.wait()
            errors.close()


def compare(servers, jobs, pairs):
    rows, reference, charts = [], None, {}
    for pair in range(pairs):
        for label in (["count", "bytes"] if pair % 2 == 0 else ["bytes", "count"]):
            row, checks, values = trial(servers[label], label, jobs)
            reference = reference or checks
            assert checks == reference, "Strategy results differ"
            for index, value in enumerate(values):
                if value:
                    assert charts.setdefault(index, value) == value, "Chart values differ"
            rows.append(row)
    return rows


if __name__ == "__main__":
    args = sys.argv[1:]
    report = {"mixed": compare({"count": args[0], "bytes": args[1]}, MIXED, 5)}
    if "--locks" in args:
        report["locks"] = compare({"count": args[3], "bytes": args[4]}, MIXED, 1)
    Path(__file__).with_name("bte6-" + sys.platform + ".json").write_text(json.dumps(report, indent=2))
