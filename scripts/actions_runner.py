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


STYLE = "body{background:#07090e;color:#dfe6f3;font:16px -apple-system,sans-serif;padding:40px}a{color:#4da3ff}" \
        ".card{display:inline-block;margin:10px 14px 0 0;padding:22px 28px;border:1px solid #1e2839;border-radius:12px;" \
        "background:#0e131d;font-size:20px;font-weight:600;text-decoration:none}"


def _page(title, head, body):
    return (f'<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,'
            f'initial-scale=1"><title>{title}</title>{head}<style>{STYLE}</style></head><body>{body}</body></html>')


def publish(url: str | None, note: str):
    if os.getenv("NO_PUBLISH") == "1":
        print("PUBLISH", url, note)
        return
    now = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d %H:%M IST")
    pages = {
        "": ("Market-Making Desks", ""),
        "india": ("Indian Stocks — NSE Market-Making Desk", "/"),
        "us": ("US Stocks — Market-Making Desk", "/us/"),
    }
    for sub, (title, path) in pages.items():
        d = DOCS / sub if sub else DOCS
        d.mkdir(parents=True, exist_ok=True)
        if not sub:
            body = (f"<h2>Market-Making Desks</h2><a class='card' href='india/'>🇮🇳 Indian Stocks (NSE)</a>"
                    f"<a class='card' href='us/'>🇺🇸 US Stocks</a><p style='color:#7d8aa5'>"
                    f"{'Live since ' + now if url else 'Offline between sessions · updated ' + now}</p>")
            html = _page(title, "", body)
        else:
            # Look up the live address at open time (fresh, never cached), so a run hand-off can't leave a stale link.
            js = ("<script>fetch('" + ("../" if sub else "") + "live.json?t='+Date.now(),{cache:'no-store'}).then(r=>r.json())"
                  ".then(j=>{if(j.url){location.replace(j.url+'" + path + "');}else{document.getElementById('st').textContent="
                  "'Offline between sessions. Starts automatically ~40 min before the session (NSE 09:00 IST · US 09:00 ET), Mon–Fri. This page retries every minute.';setTimeout(()=>location.reload(),60000)}})"
                  ".catch(()=>setTimeout(()=>location.reload(),5000))</script>")
            html = _page(title, "", f"<h2>{title}</h2><p id='st'>Opening the live desk…</p>{js}")
        (d / "index.html").write_text(html)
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


def code_changed() -> bool:
    """True if main has new commits that touch anything other than docs/ (the bot's own page updates)."""
    try:
        subprocess.run(["git", "fetch", "-q", "origin", "main"], cwd=ROOT, timeout=60)
        out = subprocess.run(["git", "diff", "--name-only", "HEAD", "origin/main", "--", ".", ":!docs"],
                             cwd=ROOT, capture_output=True, text=True, timeout=30).stdout.strip()
        return bool(out)
    except Exception:
        return False


def _one_tunnel():
    log = open(STATE / "cloudflared.log", "w+")
    p = subprocess.Popen(["cloudflared", "tunnel", "--no-autoupdate", "--protocol", "http2", "--url", "http://localhost:8080"],
                         stdout=log, stderr=subprocess.STDOUT)
    for _ in range(45):
        time.sleep(1)
        m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", (STATE / "cloudflared.log").read_text())
        if m:
            time.sleep(3)          # let the edge register the hostname before publishing it
            return p, m.group(0)
        if p.poll() is not None:
            break
    p.kill()
    print("tunnel attempt failed:", (STATE / "cloudflared.log").read_text()[-400:])
    return None, None


def start_tunnel():
    if os.getenv("NO_TUNNEL") == "1":
        return subprocess.Popen(["sleep", "100000"]), "http://local-test"
    for attempt in range(8):
        p, url = _one_tunnel()
        if url:
            return p, url
        time.sleep(min(60, 5 * (attempt + 1)))
    return subprocess.Popen(["sleep", "5"]), None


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
    if url:
        publish(url, "Run " + os.getenv("GITHUB_RUN_ID", "local"))
    t0 = time.time()
    chain = False
    last_check = 0
    while True:
        time.sleep(15)
        if app.poll() is not None:
            print("app exited — restarting")
            app = subprocess.Popen(app.args, cwd=ROOT, env=env)
        if tun.poll() is not None or not url:
            print("tunnel down — restarting")
            tun, url = start_tunnel()
            if url:
                publish(url, "Tunnel restarted")
        if time.time() - t0 > MAX_RUN_S:
            chain = True
            break
        if time.time() - last_check > 60:
            last_check = time.time()
            if int(time.time() - t0) % 180 < 61 and code_changed():
                print("new code on main — handing off to a fresh run")
                chain = True
                break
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
