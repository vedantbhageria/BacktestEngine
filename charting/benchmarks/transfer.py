"""Measure Go gateway and Rust Arrow chart access using a persistent HTTP connection."""
import argparse
import http.client
import json
import statistics
import time
from urllib.parse import urlencode, urlsplit


def request(connection, method, path, headers=None):
    start = time.perf_counter()
    connection.request(method, path, headers=headers or {})
    response = connection.getresponse()
    first_byte = time.perf_counter()
    payload = response.read()
    end = time.perf_counter()
    if response.status != 200:
        raise RuntimeError(f"{path}: {response.status} {payload[:500]!r}")
    timing = {}
    for metric in (response.getheader("Server-Timing") or "").split(","):
        if ";dur=" in metric:
            name, duration = metric.strip().split(";dur=")
            timing[name + "_ms"] = float(duration)
    return payload, {
        "bytes": len(payload),
        "first_byte_ms": (first_byte - start) * 1_000,
        "body_ms": (end - first_byte) * 1_000,
        "total_ms": (end - start) * 1_000,
        **timing,
    }


def median(samples):
    return {key: round(statistics.median(row[key] for row in samples), 3) for key in samples[0]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:18765")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--output")
    args = parser.parse_args()
    url = urlsplit(args.url)
    connection = http.client.HTTPConnection(url.hostname, url.port, timeout=120)
    symbols, _ = request(connection, "GET", "/api/symbols")
    assert len(json.loads(symbols)) == 100
    control = median([request(connection, "GET", "/api/symbols")[1] for _ in range(30)])
    payload, run_request = request(
        connection, "POST", "/api/backtest?symbol=ALL&fast=20&slow=50&lots=50",
        {"X-Backtest-Request": "run"},
    )
    run = json.loads(payload)
    assert run["instrument_count"] == 100 and run["total_bars"] == 13_104_000
    charts = []
    for name, symbol, options in [
        ("viewport", "BTCUSDT", {"offset": 130820, "rows": 220}),
        ("1 day", "BTCUSDT", {"days": 1}),
        ("7 days", "BTCUSDT", {"days": 7}),
        ("all", "BTCUSDT", {"days": 91}),
        ("switch instrument", "ETHUSDT", {"days": 7}),
    ]:
        path = "/api/chart?" + urlencode({"run_id": run["run_id"], "symbol": symbol, **options})
        samples = []
        for _ in range(args.rounds):
            arrow, timings = request(connection, "GET", path)
            assert arrow[:6] == b"ARROW1" and arrow[-6:] == b"ARROW1"
            samples.append(timings)
        charts.append({"name": name, "symbol": symbol, **median(samples)})
    connection.close()
    report = {
        "rounds": args.rounds,
        "control": control,
        "compute_ms": run["compute_ms"],
        "run_request": run_request,
        "total_bars": run["total_bars"],
        "summary": run["summary"],
        "charts": charts,
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as file:
            file.write(text + "\n")


if __name__ == "__main__":
    main()
