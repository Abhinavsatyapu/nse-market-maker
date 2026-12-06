"""
NSE Market-Maker Desk — FastAPI service.

Daily cycle (IST, Mon–Fri):
  08:45  volatility screener picks today's universe (top ATR% liquid names)
  09:00  PRE-OPEN: price discovery, gap check, radar warm-up (no quotes)
  09:15  continuous quoting (opening guard widens spreads to 09:20)
  15:15  unwind: only inventory-reducing quotes
  15:20  hard flatten → 15:30 close, flat overnight, day summary saved

The service never sleeps: it self-pings its public URL and a GitHub Action
pings /health on a schedule.
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response

from . import clock as ck
from .engine import CLOSE, OPEN, PREOPEN, Config, Engine
from .feeds import INDEX_SYM, SimFeed, YahooFeed
from .store import Store, days, decisions, events as ev_table, fills as fill_table
from .universe import fallback_universe, screen

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("app")

FEED = os.getenv("FEED", "yahoo").lower()          # yahoo | sim
SIM_SPEED = float(os.getenv("SIM_SPEED", "30"))     # simulated seconds per real second
TOP_N = int(os.getenv("TOP_N", "8"))
EXECUTION = "PAPER"                                 # live broker adapter not enabled in this build


def env_cfg() -> Config:
    c = Config()
    for k, v in c.to_dict().items():
        e = os.getenv("MM_" + k.upper())
        if e is not None:
            setattr(c, k, type(v)(e) if not isinstance(v, bool) else e.lower() in ("1", "true", "yes"))
    return c


class Desk:
    def __init__(self):
        self.store = Store()
        self.cfg = env_cfg()
        self.engine = self._new_engine()
        self.universe: list = []
        self.day = ck.now_ist().strftime("%Y-%m-%d")
        self.phase = "STARTING"
        self.feed_name = FEED
        self.feed_note = ""
        self.last_tick_ts = 0.0
        self.ticks = 0
        self.sim_clock = PREOPEN - 60
        self.started = time.time()
        self.holiday = False

    def _new_engine(self):
        return Engine(self.cfg, on_fill=self._on_fill, on_event=self._on_event)

    def _on_fill(self, f):
        self.store.put(fill_table, {"day": self.day, **f.to_dict()})

    def _on_event(self, lvl, msg, clk):
        self.store.put(ev_table, {"day": self.day, "clock": clk, "lvl": lvl, "msg": msg})

    def clock(self) -> int:
        return int(self.sim_clock) if FEED == "sim" else ck.clock_seconds()

    async def build_universe(self):
        try:
            u = await screen(top_n=TOP_N)
            if not any(x["selected"] for x in u):
                raise RuntimeError("screener returned nothing")
        except Exception as e:
            log.warning("screener failed (%s) — using fallback list", e)
            u = fallback_universe()
        self.universe = u
        self.engine = self._new_engine()
        for x in u:
            if x["selected"]:
                self.engine.add(x["sym"], x["close"], x["atr"])
        self.engine.event("INFO", f"{self.day}: universe = " + ", ".join(x["name"] for x in u if x["selected"]))

    def snapshot_decisions(self):
        clk = self.clock()
        for b in self.engine.books.values():
            self.store.put(decisions, {"day": self.day, "ts": time.time(), "clock": clk, "sym": b.sym, "last": b.last,
                                       "bid": b.bid, "ask": b.ask, "inv_clips": b.inv / b.clip, "tox": b.tox,
                                       "flow_imb": b.flow_imb, "idx_z": b.idx_z, "skew": b.r - b.last,
                                       "delta": b.delta, "state": b.state, "net": b.mtm()})

    def close_day(self):
        t = self.engine.totals()
        t["books"] = [b.snapshot() for b in self.engine.books.values()]
        self.store.put(days, {"day": self.day, "summary": json.dumps(t)})
        self.engine.event("INFO", f"Day closed. Net ₹{t['net']:,.0f}, open positions {t['open_positions']}")

    # ------------------------------------------------------------------ live (Yahoo) loop
    async def run_live(self):
        while True:
            now = ck.now_ist()
            clk = ck.clock_seconds(now)
            self.day = now.strftime("%Y-%m-%d")
            if not ck.is_weekday(now):
                self.phase = "WEEKEND"
                await asyncio.sleep(60)
                continue
            if clk < PREOPEN - 15 * 60:
                self.phase = "OVERNIGHT"
                await asyncio.sleep(30)
                continue
            if clk >= CLOSE + 60:
                self.phase = "CLOSED"
                await asyncio.sleep(60)
                continue
            # 08:45 → build universe and trade the day
            self.phase = "SCREENING"
            self.holiday = False
            await self.build_universe()
            feed = YahooFeed(list(self.engine.books.keys()), poll_s=float(os.getenv("POLL_S", "3")))
            self.feed_note = feed.latency_note
            last_snap = 0.0
            last_hb = 0.0
            async for kind, sym, px, ts in feed.stream():
                clk = ck.clock_seconds()
                self.phase = self._phase(clk)
                self.ticks += 1
                self.last_tick_ts = ts
                if kind == "index":
                    self.engine.on_index(ts, px)
                else:
                    self.engine.on_tick(sym, px, clk, ts)
                if clk >= OPEN + 300 and feed.last_mkt_time and not ck.same_ist_day(feed.last_mkt_time):
                    self.holiday = True
                    self.phase = "HOLIDAY"
                    self.engine.event("INFO", "No prints for today after the open → exchange holiday. Standing down.")
                    break
                if time.time() - last_hb >= 1.0:
                    last_hb = time.time()
                    self.engine.heartbeat(clk, ts)
                if time.time() - last_snap > 5:
                    last_snap = time.time()
                    self.snapshot_decisions()
                if clk >= CLOSE:
                    break
            if not self.holiday:
                self.close_day()
            # wait until the session is over before looping
            while ck.clock_seconds() < CLOSE + 60 and ck.now_ist().strftime("%Y-%m-%d") == self.day:
                self.phase = "HOLIDAY" if self.holiday else "CLOSED"
                await asyncio.sleep(30)

    # ------------------------------------------------------------------ simulated loop (demo / test)
    async def run_sim(self):
        while True:
            self.day = ck.now_ist().strftime("%Y-%m-%d") + "-sim"
            await self.build_universe()
            seeds = {b.sym: (b.last, b.sigma_day) for b in self.engine.books.values()}
            feed = SimFeed(seeds)
            self.feed_note = f"Simulated ×{SIM_SPEED:g}"
            self.sim_clock = PREOPEN - 60
            last_snap = 0
            while self.sim_clock < CLOSE + 30:
                self.sim_clock += 1
                clk = int(self.sim_clock)
                self.phase = self._phase(clk)
                for kind, sym, px, ts in feed.step(1.0):
                    self.ticks += 1
                    self.last_tick_ts = ts
                    if kind == "index":
                        self.engine.on_index(clk, px)
                    else:
                        self.engine.on_tick(sym, px, clk, clk)
                self.engine.heartbeat(clk, clk)
                if clk - last_snap >= 15:
                    last_snap = clk
                    self.snapshot_decisions()
                await asyncio.sleep(1.0 / SIM_SPEED)
            self.close_day()
            self.phase = "CLOSED"
            await asyncio.sleep(20)

    @staticmethod
    def _phase(clk: int) -> str:
        if clk < PREOPEN:
            return "PRE-MARKET"
        if clk < OPEN:
            return "PRE-OPEN"
        if clk < 9 * 3600 + 20 * 60:
            return "OPEN-GUARD"
        if clk < 15 * 3600 + 15 * 60:
            return "CONTINUOUS"
        if clk < 15 * 3600 + 20 * 60:
            return "UNWIND"
        if clk < CLOSE:
            return "FLAT"
        return "CLOSED"

    def state(self) -> dict:
        e = self.engine
        clk = self.clock()
        return {
            "server_time": ck.now_ist().isoformat(), "clock": clk, "clock_hms": ck.hms(clk),
            "phase": self.phase, "day": self.day, "feed": self.feed_name, "feed_note": self.feed_note,
            "execution": EXECUTION, "ticks": self.ticks, "last_tick_age_s": round(time.time() - self.last_tick_ts, 1) if self.last_tick_ts else None,
            "uptime_s": int(time.time() - self.started), "store": self.store.kind,
            "totals": e.totals(), "books": [b.snapshot() for b in e.books.values()],
            "fills": list(e.fill_log)[:60], "events": list(e.events)[:100],
            "universe": self.universe, "config": self.cfg.to_dict(),
            "desk_hist": list(e.desk_hist),
        }


desk: Desk | None = None


async def keep_awake():
    """Self-ping the public URL so the free Render instance never idles out."""
    url = os.getenv("RENDER_EXTERNAL_URL") or os.getenv("PUBLIC_URL")
    if not url:
        return
    async with httpx.AsyncClient(timeout=10) as c:
        while True:
            try:
                await c.get(url.rstrip("/") + "/health")
            except Exception:
                pass
            await asyncio.sleep(int(os.getenv("KEEPALIVE_S", "240")))


@asynccontextmanager
async def lifespan(app: FastAPI):
    global desk
    desk = Desk()
    tasks = [asyncio.create_task(desk.run_sim() if FEED == "sim" else desk.run_live()),
             asyncio.create_task(keep_awake())]
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(title="NSE Market-Maker Desk", lifespan=lifespan)
STATIC = Path(__file__).parent / "static"


@app.middleware("http")
async def basic_auth(request: Request, call_next):
    user, pw = os.getenv("DASH_USER"), os.getenv("DASH_PASS")
    if user and pw and request.url.path != "/health":
        h = request.headers.get("authorization", "")
        ok = False
        if h.startswith("Basic "):
            try:
                u, p = base64.b64decode(h[6:]).decode().split(":", 1)
                ok = secrets.compare_digest(u, user) and secrets.compare_digest(p, pw)
            except Exception:
                ok = False
        if not ok:
            return Response(status_code=401, headers={"WWW-Authenticate": 'Basic realm="MM Desk"'})
    return await call_next(request)


@app.get("/health")
async def health():
    return {"ok": True, "phase": desk.phase if desk else "starting", "ts": time.time()}


@app.get("/api/state")
async def api_state():
    return JSONResponse(desk.state())


@app.get("/api/history")
async def api_history():
    return desk.store.history()


@app.get("/api/book/{sym}")
async def api_book(sym: str):
    b = desk.engine.books.get(sym)
    return {"hist": list(b.hist) if b else []}


@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html")
