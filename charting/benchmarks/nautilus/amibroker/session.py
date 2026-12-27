"""Drives AmiBroker through its scripting interface and measures it from outside.

The demo version cannot save a database, so every session imports the candles from
text. It also shows a reminder on the first of every four runs. That is closed with
OK like anywhere else, its time on screen is left out, and a session stops at four.
"""
import csv
import ctypes
import ctypes.wintypes as wt
from pathlib import Path
import queue
import shutil
import subprocess
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
user = ctypes.windll.user32
CALLBACK = ctypes.WINFUNCTYPE(ctypes.c_bool, wt.HWND, wt.LPARAM)
# The window's title, and the button that carries on without changing anything.
PROMPTS = {"Please purchase AmiBroker!": "OK", "AmiBroker": "No"}


def text(window):
    buffer = ctypes.create_unicode_buffer(500)
    user.SendMessageTimeoutW(window, 13, 500, buffer, 2, 200, None)
    return buffer.value


def pids():
    listing = subprocess.run(["tasklist", "/fi", "imagename eq Broker.exe", "/fo", "csv", "/nh"], capture_output=True, text=True).stdout
    return {int(line.split('","')[1]) for line in listing.splitlines() if line.startswith('"Broker.exe"')}


def prompt(process):
    """The first message box that waits for an answer, as (window, title)."""
    found = []

    def visit(window, _):
        owner, kind = wt.DWORD(), ctypes.create_unicode_buffer(20)
        user.GetWindowThreadProcessId(window, ctypes.byref(owner))
        user.GetClassNameW(window, kind, 20)
        if owner.value == process and kind.value == "#32770" and user.IsWindowVisible(window) and text(window) in PROMPTS:
            found.append((window, text(window)))
        return True
    user.EnumWindows(CALLBACK(visit), 0)
    return found[0] if found else None


def press(window, name):
    def visit(child, _):
        if text(child).replace("&", "") == name:
            user.PostMessageW(child, 0xF5, 0, 0)
        return True
    user.EnumChildWindows(window, CALLBACK(visit), 0)


def session(candles, count, runs, measure, disk_read):
    if runs > 4:
        raise ValueError("The demo allows four runs between reminders")
    if pids():
        raise RuntimeError("Close AmiBroker first")
    folder = Path(tempfile.mkdtemp(prefix="amibroker-"))
    trades = folder / "trades.csv"
    disk, started = disk_read(), time.perf_counter()
    script = subprocess.Popen(["cscript", "//nologo", HERE / "run.js", folder / "database", candles, str(count), str(runs), trades],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines = queue.Queue()
    threading.Thread(target=lambda: [lines.put((time.perf_counter(), line.split())) for line in script.stdout] + [lines.put(None)], daemon=True).start()
    process = handle = None
    before, shown, results, ready, imported = started, 0.0, [], 0, 0
    try:
        while True:
            if process is None:
                process = next(iter(pids()), None)
                # Query rights only, and it keeps the counters readable after the program ends.
                handle = process and ctypes.windll.kernel32.OpenProcess(0x1000 | 0x0400, False, process)
            elif box := prompt(process):
                opened = time.perf_counter()
                press(box[0], PROMPTS[box[1]])
                while user.IsWindow(box[0]) and time.perf_counter() - opened < 10:
                    time.sleep(0.001)
                shown += time.perf_counter() - opened
            if time.perf_counter() - before > 300:
                raise RuntimeError("AmiBroker stopped responding, or shows a message this script does not know")
            try:
                event = lines.get(timeout=0.005)
            except queue.Empty:
                continue
            if event is None:
                raise RuntimeError("run.js stopped early")
            now, words = event
            if words[0] == "ready":
                ready = (now - started - shown) * 1000
            elif words[0] == "imported":
                imported = (now - started - shown) * 1000
            elif words[0] == "run":
                results.append({"ms": (now - before - shown) * 1000, "disk_mib": (disk_read() - disk) / 1048576, **measure(handle)})
                before, shown, disk = now, 0.0, disk_read()
            elif words[0] == "done":
                break
            else:
                raise RuntimeError(" ".join(words))
        with trades.open() as file:
            rows = list(csv.DictReader(file))
        # The list has closed trades, rounded to cents. AmiBroker does not report fees or signals here.
        closed = sum(not row["Trade"].startswith("Open") for row in rows)
        for result in results:
            result.update(fills=len(rows) + closed, orders=len(rows) + closed, open=len(rows) - closed,
                          equity=100_000 + sum(float(row["Profit"]) for row in rows))
        return {"ready_ms": ready, "imported_ms": imported, "runs": results}
    finally:
        script.kill()
        if process:  # started by this session, with a throwaway database
            subprocess.run(["taskkill", "/pid", str(process), "/f"], capture_output=True)
            ctypes.windll.kernel32.CloseHandle(handle)
        time.sleep(0.5)
        shutil.rmtree(folder, ignore_errors=True)
