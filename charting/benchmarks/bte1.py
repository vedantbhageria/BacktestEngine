"""Isolated BTE-1 benchmark. Generate a separate binary from the chart service."""
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from multiplex import chart, request, strategy

root = Path(__file__).resolve().parents[1]
windows = sys.platform == "win32"
build = root / "desktop/.build" if windows else root.parent / "benchmarks/parquet_page_benchmark/target"
target = build / "rust-target" if windows else build
dataset = (root / "desktop/data" if windows else root.parent / "data/synthetic") / "crypto_1m_2026-09-21_to_2026-12-21"
gateway = build / "backtest_gateway.exe" if windows else root / "gateway/backtest_gateway"
server = target / "release" / ("bte1.exe" if windows else "bte1")

def compile_bench():
    # Instrument ordered fills only in the audit build. Use the real HTTP mode switch.
    src = (root / "src/main.rs").read_text(encoding="utf8")
    def change(old, new):
        nonlocal src
        if src.count(old) != 1:
            raise ValueError("Review benchmark patch for " + old)
        src = src.replace(old, new)
    change("struct EmaCrossover {", """struct EmaCrossover {
    audit: Option<std::collections::hash_map::DefaultHasher>,""")
    change("    let strategy = EmaCrossover {", """    let strategy = EmaCrossover {
        audit: std::env::var_os("BTE_AUDIT").map(|_| Default::default()),""")
    change("self.fill_count += 1;", """self.fill_count += 1;
            if let Some(hash) = &mut self.audit {
                use std::hash::Hash;
                (update.report.timestamp_ns, update.order.id.value(), update.report.sequence,
                 update.order.request.instrument.slot, update.order.request.side == Side::Buy,
                 fill.price_ticks, fill.quantity_lots).hash(hash);
            }""")
    change("    let strategy = engine.into_strategy();", """    if let Some(hash) = &strategy.audit {
        use std::hash::Hasher;
        println!("{}", serde_json::json!({"hash": hash.finish(), "lots": portfolio.quantity_lots(0).unwrap(),
            "cash": balance.cash.to_string(), "equity": balance.equity()?.to_string()}));
    }
    let strategy = engine.into_strategy();""")
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        work = Path(tmp)
        shutil.copytree(root / "src", work / "src")
        (work / "src/main.rs").write_text(src, encoding="utf8")
        manifest = (root / "Cargo.toml").read_text().replace('path = ".."', 'path = "../.."')
        (work / "Cargo.toml").write_text(manifest.replace('name = "backtest_chart_server"', 'name = "bte1"'))
        shutil.copy(root / "Cargo.lock", work)
        env = dict(os.environ, CARGO_TARGET_DIR=str(target), RUSTFLAGS="-C target-cpu=native")
        subprocess.run([str(Path.home()/".cargo/bin/cargo"), "build", "--offline", "--release"], cwd=work, env=env, check=True)

def ram(pid):
    if not windows:
        fields = Path(f"/proc/{pid}/status").read_text().splitlines()
        values = {l.split(":")[0]: int(l.split()[1])/1024 for l in fields if l.startswith(("VmRSS:", "VmHWM:"))}
        return values["VmRSS"], values["VmHWM"]
    import ctypes as c
    class Counters(c.Structure):
        _fields_ = [("cb", c.c_uint32), ("faults", c.c_uint32), ("peak", c.c_size_t),
                    ("rss", c.c_size_t), ("other", c.c_size_t*6)]
    handle = c.windll.kernel32.OpenProcess(0x410, False, pid)
    counters = Counters()
    try:
        if not handle or not c.windll.psapi.GetProcessMemoryInfo(handle, c.byref(counters), c.sizeof(counters)):
            raise c.WinError()
        return counters.rss/1048576, counters.peak/1048576
    finally:
        if handle:
            c.windll.kernel32.CloseHandle(handle)

def trial(mode, workload):
    def run():
        _, raw, _ = request(base, "/api/backtest", {"symbol":"ALL", "fast":20, "slow":50, "lots":50,
            "summary_only":str(mode=="summary").lower()}, True)
        result = json.loads(raw)
        assert result["summary_only"] == (mode=="summary") and bool(result["run_id"]) == (mode=="full")
        return {"compute_ms":result["compute_ms"], "summary":result["summary"], "positions":result["positions"],
                "bars":result["total_bars"], "run_id":result["run_id"]}
    with tempfile.TemporaryDirectory(dir=build if windows else "/dev/shm") as directory:
        d = Path(directory)
        sock, arrow = d/"b.sock", d/"arrow"
        arrow.mkdir(mode=0o700)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            addr = "127.0.0.1:"+str(listener.getsockname()[1])
        base = "http://"+addr
        env = os.environ.copy()
        if workload == "audit":
            env["BTE_AUDIT"]="1"
        engine = subprocess.Popen([server,dataset,sock,arrow],env=env,stdout=subprocess.PIPE,text=True)
        try:
            assert "100 instruments" in engine.stdout.readline()
            proxy = subprocess.Popen([gateway,"-listen",addr,"-socket",sock,"-transfer-dir",arrow,"-web",root/"web"],stderr=subprocess.DEVNULL)
            try:
                for _ in range(100):
                    try:
                        _, raw, ipc = request(base,"/api/symbols")
                        break
                    except OSError:
                        time.sleep(.05)
                else:
                    raise RuntimeError("Gateway startup failed")
                symbols = json.loads(raw)
                assert ipc=="multiplex" and len(symbols)==100
                if workload=="single":
                    run()  # Warm the selected replay path before the timed request.
                if workload=="mixed":
                    # Pin a separate chartable run for identical viewport requests in both modes.
                    reference = strategy(base,19,50)
                before, prior_peak = ram(engine.pid)
                result = dict(mode=mode,workload=workload,baseline_mib=before,prior_peak_mib=prior_peak)
                if workload=="mixed":
                    with concurrent.futures.ThreadPoolExecutor(14) as pool:
                        begin=time.perf_counter()
                        jobs=[pool.submit(run) for _ in range(2)]
                        time.sleep(.15)
                        pages=[pool.submit(chart,base,reference["run_id"],symbols[j],2000+j*1024) for j in range(12)]
                        slices=[job.result() for job in pages]
                        result["charts_first"]=all(not job.done() for job in jobs)
                        result["chart_ms"]=[s["elapsed_ms"] for s in slices]
                        result["payloads"]=[s["sha256"] for s in slices]
                        runs=[job.result() for job in jobs]
                        result["wall_ms"]=(time.perf_counter()-begin)*1000
                else:
                    runs=[run()]
                    if workload=="audit":
                        result["audit"]=json.loads(engine.stdout.readline())
                result["end_mib"],result["peak_mib"]=ram(engine.pid)
                if workload=="mixed":
                    # Arrow metadata includes a unique run ID. Compare against
                    # the same run after the timed window and RAM measurement.
                    for j, expected in enumerate(result["payloads"]):
                        assert chart(base,reference["run_id"],symbols[j],2000+j*1024)["sha256"] == expected
                result["runs"]=[{k:v for k,v in run.items() if k!="run_id"} for run in runs]
                assert all(run["bars"]==13104000 for run in runs)
                print(mode,workload,round(runs[0]["compute_ms"]),round(result["peak_mib"]),flush=True)
                return result
            finally:
                proxy.terminate()
                proxy.wait()
        finally:
            engine.terminate()
            engine.wait()

if __name__=="__main__":
    if "--build" in sys.argv:
        compile_bench()
        sys.exit()
    files=sorted(dataset.glob("*.parquet"))
    assert len(files)==100
    digest=hashlib.sha256()
    for file in files:
        digest.update(file.name.encode())
        digest.update(file.read_bytes())
    report={"dataset":digest.hexdigest(),"platform":sys.platform,"trials":[]}
    output=Path(__file__).with_name("bte1-app-"+sys.platform+".json")
    workloads = [("audit",1),("single",3),("mixed",3)]
    if "--mixed-only" in sys.argv:
        saved = json.loads(output.read_text())
        assert saved["dataset"] == report["dataset"]
        report["trials"] = [row for row in saved["trials"] if row["workload"] != "mixed"]
        assert len(report["trials"]) == 8
        reference = report["trials"][0]["runs"][0]["summary"]
        positions = report["trials"][0]["runs"][0]["positions"]
        workloads = [("mixed",3)]
    for workload, repetitions in workloads:
        for i in range(repetitions):
            for mode in (["full","summary"] if i%2==0 else ["summary","full"]):
                row=trial(mode,workload)
                if not report["trials"]:
                    reference=row["runs"][0]["summary"]
                    positions=row["runs"][0]["positions"]
                    audit=row["audit"]
                assert all(run["summary"]==reference and run["positions"]==positions for run in row["runs"])
                if workload=="audit":
                    assert row["audit"]==audit
                if workload=="mixed":
                    assert row["charts_first"]
                    row.pop("payloads")
                    row["verified_chart_pages"] = 12
                report["trials"].append(row)
                output.write_text(json.dumps(report,indent=2))
