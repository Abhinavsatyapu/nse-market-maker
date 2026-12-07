"""
Run the market-making desk inside a GitHub Actions job.

* Exits at once if another run is already active, or if no market session is near.
* Starts the app + a Cloudflare quick tunnel, publishes the live URL to GitHub Pages (docs/).
* Runs until both markets are done for now, or until ~5h35m (GitHub's job limit is 6h);
  then shuts down cleanly (engine state is dumped) and asks the workflow to chain the next run.
Outputs (GITHUB_OUTPUT): ran=true|false, chain=true|false
"""
from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "state"
DOCS = ROOT / "docs"
MAX_RUN_S = int(os.getenv("MAX_RUN_S", str(5 * 3600 + 35 * 60)))
WINDOWS = {  # local session windows with margins (start, end) in seconds since local midnight
    "NSE": (ZoneInfo("Asia/Kolkata"), 8 * 3600 + 35 * 60, 15 * 3600 + 36 * 60),
    "US": (ZoneInfo("America/New_York"), 8 * 3600 + 35 * 60, 16 * 3600 + 6 * 60),
}
LEAD_S = 40 * 60   # start this early before a window opens


def out(**kw):
    p = os.getenv("GITHUB_OUTPUT")
    line = "\n".join(f"{k}={v}" for k, v in kw.items()) + "\n"
    if p:
        with open(p, "a") as f:
            f.write(line)
    print("OUTPUT", line.strip())


def window_state(now_utc: datetime):
    """Return (any_active_now, seconds_until_next_window_start among today's windows)."""
    active, nxt = False, None
    for code, (tz, a, b) in WINDOWS.items():
        loc = now_utc.astimezone(tz)
        if loc.weekday() >= 5:
            continue
        s = loc.hour * 3600 + loc.minute * 60 + loc.second
        if a <= s < b:
            active = True
        elif s < a:
            nxt = (a - s) if nxt is None else min(nxt, a - s)
    return active, nxt


def gh(*args) -> str:
    return subprocess.run(["gh", *args], capture_output=True, text=True, timeout=60).stdout


def other_active_run() -> bool:
    me = os.getenv("GITHUB_RUN_ID", "0")
    prev = os.getenv("PREV_RUN", "")
    wf = os.getenv("WORKFLOW_FILE", "run-desk.yml")
    try:
        runs = json.loads(gh("run", "list", "--workflow", wf, "--json", "databaseId,status", "-L", "20") or "[]")
    except Exception:
        return False
    for r in runs:
        rid = str(r["databaseId"])
        if rid in (me, prev):
            continue
        if r["status"] in ("in_progress", "queued", "waiting") and int(rid) < int(me):
            return True
    return False


def publish(url: str | None, note: str):
    if os.getenv("NO_PUBLISH") == "1":
        print("PUBLISH", url, note)
        return
    DOCS.mkdir(exist_ok=True)
    now = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d %H:%M IST")
    if url:
        body = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Market-Making Desk</title><meta http-equiv="refresh" content="0; url={url}/">
<style>body{{background:#07090e;color:#dfe6f3;font:16px -apple-system,sans-serif;padding:40px}}a{{color:#4da3ff}}</style></head>
<body><h2>Market-Making Desk is live</h2><p>Redirecting… <a href="{url}/">NSE desk</a> · <a href="{url}/us/">US desk</a></p>
<p style="color:#7d8aa5">Live since {now}. {note}</p></body></html>"""
    else:
        body = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Market-Making Desk</title><meta http-equiv="refresh" content="120">
<style>body{{background:#07090e;color:#dfe6f3;font:16px -apple-system,sans-serif;padding:40px}}</style></head>
<body><h2>Desk is offline between sessions</h2><p>{note}</p><p style="color:#7d8aa5">Updated {now}. This page refreshes every 2 minutes.</p>
<p>It starts automatically ~40 min before NSE (09:00 IST) and US (09:00 ET) sessions, Mon–Fri.</p></body></html>"""
    (DOCS / "index.html").write_text(body)
    (DOCS / "live.json").write_text(json.dumps({"url": url, "updated": now, "note": note}))
    for _ in range(4):
        subprocess.run(["git", "add", "docs"], cwd=ROOT)
        r = subprocess.run(["git", "commit", "-qm", f"desk: {'live ' + url if url else 'offline'} [skip ci]"], cwd=ROOT)
        if r.returncode != 0:
            return
        subprocess.run(["git", "pull", "-q", "--rebase", "-X", "theirs", "origin", "main"], cwd=ROOT)
        if subprocess.run(["git", "push", "-q", "origin", "HEAD:main"], cwd=ROOT).returncode == 0:
            return
        time.sleep(3)


def start_tunnel():
    log = open(STATE / "cloudflared.log", "w+")
    if os.getenv("NO_TUNNEL") == "1":
        return subprocess.Popen(["sleep", "100000"]), "http://local-test"
    p = subprocess.Popen(["cloudflared", "tunnel", "--no-autoupdate", "--url", "http://localhost:8080"],
                         stdout=log, stderr=subprocess.STDOUT)
    url = None
    for _ in range(90):
        time.sleep(1)
        txt = (STATE / "cloudflared.log").read_text()
        m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", txt)
        if m:
            url = m.group(0)
            break
    return p, url


def main():
    STATE.mkdir(exist_ok=True)
    now = datetime.now(ZoneInfo("UTC"))
    active, nxt = window_state(now)
    if not active and (nxt is None or nxt > LEAD_S) and os.getenv("FORCE_RUN") != "1":
        print("No session near — nothing to do.")
        out(ran="false", chain="false")
        return
    if other_active_run():
        print("Another desk run is active — exiting.")
        out(ran="false", chain="false")
        return
    env = dict(os.environ, STATE_FILE=str(STATE / "state.json"),
               DATABASE_URL=f"sqlite:///{STATE / 'mm.db'}", FEED=os.getenv("FEED", "auto"), PORT="8080")
    app = subprocess.Popen([sys.executable, "-m", "uvicorn", "mm.app:app", "--host", "127.0.0.1", "--port", "8080",
                            "--workers", "1", "--loop", "uvloop", "--http", "httptools"], cwd=ROOT, env=env)
    time.sleep(4)
    tun, url = start_tunnel()
    print("TUNNEL", url)
    publish(url, "Run " + os.getenv("GITHUB_RUN_ID", "local"))
    t0 = time.time()
    chain = False
    last_check = 0
    while True:
        time.sleep(15)
        if app.poll() is not None:
            print("app exited — restarting")
            app = subprocess.Popen(app.args, cwd=ROOT, env=env)
        if tun.poll() is not None:
            print("tunnel exited — restarting")
            tun, url = start_tunnel()
            publish(url, "Tunnel restarted")
        if time.time() - t0 > MAX_RUN_S:
            chain = True
            break
        if time.time() - last_check > 60:
            last_check = time.time()
            active, nxt = window_state(datetime.now(ZoneInfo("UTC")))
            if not active and (nxt is None or nxt > LEAD_S):
                break
            if not active and nxt is not None and time.time() - t0 + nxt > MAX_RUN_S:
                chain = True    # idle gap but next window soon: hand off rather than overrun
                break
    app.send_signal(signal.SIGTERM)
    try:
        app.wait(timeout=40)
    except subprocess.TimeoutExpired:
        app.kill()
    tun.terminate()
    if not chain:
        publish(None, "Session finished; state saved.")
    out(ran="true", chain="true" if chain else "false")


if __name__ == "__main__":
    main()
