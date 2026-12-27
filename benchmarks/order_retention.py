"""Run the Windows BTE-4 stress test or verify and plot an existing CSV."""
import argparse
import csv
from math import log10
from pathlib import Path
from statistics import median
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ("mode,width,orders,seconds,live_bytes,peak_working_set,archive_bytes,"
           "callback_hash,callbacks,rejected,cash,equity,fees,realized_pnl,lots,trial")
CHECKPOINTS = (10_000, 100_000, 1_000_000, 10_000_000)
MODES = ("original", "compact", "async", "slots")


def run(original, removed, output, overflow=False):
    sources = {"original": original, "slots": ROOT}
    if removed:
        sources |= {"compact": removed, "async": removed}
    modes = tuple(mode for mode in MODES if mode in sources)
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        folder = Path(tmp)
        for mode in modes:
            lib = folder / f"lib{mode}.rlib"
            compiler = ["rustc", "-O", "--edition=2024"]
            subprocess.run(compiler + ["--crate-type=rlib", "--crate-name=backtest_engine",
                                       sources[mode] / "src/lib.rs", "-o", lib], check=True)
            flags = {"original": ["--cfg", "baseline"], "compact": [],
                     "async": ["--cfg", "background"], "slots": ["--cfg", "slots"]}[mode]
            subprocess.run(compiler + flags + [ROOT / "benchmarks/order_retention.rs",
                           "--extern", f"backtest_engine={lib}", "-o", folder / f"{mode}.exe"], check=True)
        with output.open("x", encoding="utf8") as f:
            print(COLUMNS, file=f)
            for trial in range(1, 6):
                for width in ((1024,) if overflow else (1, 100)):
                    shift = (trial - 1) % len(modes)
                    for mode in modes[shift:] + modes[:shift]:
                        print(trial, width, mode, flush=True)
                        lines = subprocess.check_output([folder / f"{mode}.exe", str(width),
                            "1024000" if overflow else "10000000", folder / "orders.bin"], text=True)
                        for line in lines.splitlines():
                            print(f"{line},{trial}", file=f, flush=True)


def verify(path):
    with path.open(encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    modes = tuple(mode for mode in MODES if any(r["mode"] == mode for r in rows))
    assert modes in (MODES[:2], MODES[:3], MODES, ("original", "slots"))
    overflow = any(r["width"] == "1024" for r in rows)
    widths = (1024,) if overflow else (1, 100)
    checkpoints = (1_024_000,) if overflow else CHECKPOINTS
    assert len(rows) == len(widths) * len(checkpoints) * 5 * len(modes)
    groups = {}
    for width in widths:
        for n in checkpoints:
            subset = [r for r in rows if int(r["width"]) == width and int(r["orders"]) == n]
            outcomes = {tuple(r[k] for k in COLUMNS.split(",")[7:-1]) for r in subset}
            assert len(outcomes) == 1, (width, n, outcomes)
            for mode in modes:
                samples = [r for r in subset if r["mode"] == mode]
                assert sorted(int(r["trial"]) for r in samples) == list(range(1, 6))
                for r in samples:
                    assert int(r["callbacks"]) == n * 5 // 4 and int(r["rejected"]) == n // 4
                    assert int(r["archive_bytes"]) == (104 * n if mode != "original" else 0)
                    if mode != "original" and not overflow:
                        assert int(r["live_bytes"]) < 2**20
                times = [float(r["seconds"]) for r in samples]
                stats = {k: median(int(r[k]) for r in samples) / 2**20
                         for k in ("live_bytes", "peak_working_set", "archive_bytes")}
                stats["rate"] = n / median(times) / 1000
                groups[width, mode, n] = stats
                if n == checkpoints[-1]:
                    print(width, mode, "seconds min/median/max", min(times), median(times), max(times), stats)
    for width in widths:
        def times(mode):
            return {int(r["trial"]): float(r["seconds"]) for r in rows
                    if r["mode"] == mode and int(r["width"]) == width
                    and int(r["orders"]) == checkpoints[-1]}

        candidate = modes[-1]
        for other in modes[:-1]:
            base, trial = times(other), times(candidate)
            gains = [100 * (base[i] / trial[i] - 1) for i in sorted(base)]
            delta = 100 * (median(base.values()) / median(trial.values()) - 1)
            print(width, candidate, "vs", other, "throughput change (%)", round(delta, 2),
                  "paired gains (%)", [round(g, 2) for g in gains],
                  "wins", sum(g > 0 for g in gains), "out of", len(gains))
    return groups


def plot(groups, path):
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="690" viewBox="0 0 1080 690">',
           '<rect width="100%" height="100%" fill="white"/>',
           '<g font-family="Segoe UI, sans-serif" fill="#1b3149" font-size="14">']

    def label(x, y, text, size=14, anchor="start", color="#1b3149"):
        svg.append(f'<text x="{x}" y="{y}" font-size="{size}" fill="{color}" text-anchor="{anchor}">{text}</text>')

    label(42, 39, "Order retention across ten million submissions", 25)
    label(42, 68, "Median of five Windows runs per series   /   One symbol   /   Cash portfolio   /   25% rejected   /   Legend numbers = active orders")
    modes = [mode for mode in MODES if (1, mode, CHECKPOINTS[0]) in groups]
    colors = ["#214d83", "#ce5d28", "#038372", "#7b40ac"]
    for j, mode in enumerate(modes):
        for k, width in enumerate((1, 100)):
            x = 42 + (1000 // (len(modes)*2))*(j*2+k)
            dash = 'stroke-dasharray="6 4"' if k else ""
            svg.append(f'<path d="M{x} 99h38" stroke="{colors[j]}" stroke-width="3" {dash}/>')
            name = {"original":"Full", "compact":"Sync", "async":"Async", "slots":"Slots"}[mode]
            label(x+43,104,f"{name} · {width}", 13, color=colors[j])
    panels = [("live_bytes","Live Rust heap · MiB (log scale)",[0.1,1,10,100,1000,10000]),
              ("peak_working_set","Peak working set · MiB (log scale)",[1,10,100,1000,10000]),
              ("archive_bytes","Scratch file · MiB",[0,250,500,750,1000]),
              ("rate","Throughput · thousand orders/s",[0,500,1000,1500,2000])]
    for i,(key,title,ticks) in enumerate(panels):
        left, top = 96 + (i%2)*520, 164 + (i//2)*251
        label(left-53,top-20,title,17)
        scale = log10 if i < 2 else float

        def y(value):
            return top + 169*(scale(ticks[-1])-scale(value))/(scale(ticks[-1])-scale(ticks[0]))

        for tick in ticks:
            label(left-10,y(tick)+5,tick,13,"end")
            svg.append(f'<path d="M{left} {y(tick)}h394" stroke="#dce4eb"/>')
        for k,text in enumerate(("10k","100k","1M","10M")):
            label(left+k*131,top+192,text,13,"middle")
        for j,mode in enumerate(modes):
            for width in (1,100):
                points = " ".join(f"{left+k*131},{y(groups[width,mode,n][key]):.2f}"
                                  for k,n in enumerate(CHECKPOINTS))
                dash = 'stroke-dasharray="6 4"' if width==100 else ""
                svg.append(f'<polyline points="{points}" stroke="{colors[j]}" fill="none" stroke-width="2.6" {dash}/>')
    label(42, 653, "Horizontal axes show cumulative orders. Overlapping lines indicate similar measurements.")
    label(42, 675, "Heap includes reserved capacity. Working set excludes filesystem cache outside the process. Scratch data is temporary.")
    path.write_text("\n".join(svg + ["</g></svg>"]), encoding="utf8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--original", type=Path, help="Pre-change source root. Omit to verify existing data.")
    parser.add_argument("--removed", type=Path,
                        help="Source root of commit 755de2a, to include the compact and async modes that the engine no longer has.")
    parser.add_argument("--run", action="store_true", help="Benchmark the modes of the current source.")
    parser.add_argument("--overflow", action="store_true", help="Use 1024 simultaneous orders for stress runs.")
    args = parser.parse_args()
    if args.run or args.original:
        run(args.original or ROOT, args.removed, args.csv, args.overflow)
    groups = verify(args.csv)
    if (1, "original", CHECKPOINTS[0]) in groups:
        plot(groups, args.csv.with_suffix(".svg"))

