"""Compare identical concurrent HTTP workloads over the two local IPC modes."""
import argparse
import concurrent.futures as futures
import hashlib
import json
import statistics
import time
import urllib.parse
import urllib.request

def request(base, path, query=None, run=False):
    url = base.rstrip("/") + path + ("?" + urllib.parse.urlencode(query) if query else "")
    req = urllib.request.Request(url, method="POST" if run else "GET",
                                 headers={"X-Backtest-Request": "run"} if run else {})
    start = time.perf_counter()
    with urllib.request.urlopen(req, timeout=125) as response:
        mode = response.headers.get("X-Backtest-IPC-Mode")
        data = response.read()
    return (time.perf_counter() - start)*1000, data, mode

def strategy(base, fast, slow):
    elapsed, data, mode = request(base, "/api/backtest", {"symbol": "ALL", "fast": fast, "slow": slow, "lots": 50}, True)
    result = json.loads(data)
    return {"elapsed_ms": elapsed, "compute_ms": result["compute_ms"], "summary": result["summary"],
            "run_id": result["run_id"], "bars": result["total_bars"]}

def chart(base, run_id, symbol, offset):
    elapsed, data, mode = request(base, "/api/chart", {"run_id": run_id, "symbol": symbol, "offset": offset, "rows": 1024, "days": 0})
    assert data.startswith(b"ARROW1")
    return {"elapsed_ms": elapsed, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}

def summarize(items):
    values = sorted(item["elapsed_ms"] for item in items)
    return {"count": len(values), "p50_ms": statistics.median(values), "p95_ms": values[int(.95*(len(values)-1))], "max_ms": values[-1]}

def measure(base, mode, rounds):
    _, raw, actual = request(base, "/api/symbols")
    assert actual == mode, (actual, mode)
    symbols = json.loads(raw)
    warm = strategy(base, 20, 50)
    print(f"{mode}: warm run {warm['compute_ms']:.0f}ms", flush=True)
    report = []
    for round in range(rounds):
        with futures.ThreadPoolExecutor(max_workers=14) as pool:
            start = time.perf_counter()
            chart_jobs = [pool.submit(chart, base, warm["run_id"], symbols[j], 2000+j*1024) for j in range(12)]
            chart_only = [job.result() for job in chart_jobs]
            idle_wall = 1000*(time.perf_counter()-start)
            start = time.perf_counter()
            runs = [pool.submit(strategy, base, 12, 26), pool.submit(strategy, base, 21, 55)]
            time.sleep(.15)
            chart_start = time.perf_counter()
            jobs = [pool.submit(chart, base, warm["run_id"], symbols[j], 2000+j*1024) for j in range(12)]
            mixed = [job.result() for job in jobs]
            charts_wall = 1000*(time.perf_counter()-chart_start)
            charts_finished_before_strategies = not any(job.done() for job in runs)
            strategies = [job.result() for job in runs]
            wall = 1000*(time.perf_counter()-start)
        assert [item["sha256"] for item in chart_only] == [item["sha256"] for item in mixed], "Inconsistent chart payloads"
        report.append({"chart_only": summarize(chart_only), "chart_only_wall_ms": idle_wall,
                       "mixed_charts": summarize(mixed), "mixed_chart_wall_ms": charts_wall,
                       "mixed_wall_ms": wall, "charts_finished_before_either_strategy": charts_finished_before_strategies,
                       "strategies": [{k:v for k,v in x.items() if k!="run_id"} for x in strategies]})
        print(f"{mode} round {round+1}: mixed chart p50 {report[-1]['mixed_charts']['p50_ms']:.2f}ms, wall {wall:.0f}ms", flush=True)
    return report

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--mode", required=True, choices=["serial","multiplex"])
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--output", required=True)
    args=parser.parse_args()
    results=measure(args.url,args.mode,args.rounds)
    with open(args.output,"w",encoding="utf-8") as file:
        json.dump({"mode":args.mode,"rounds":results}, file, indent=2)
