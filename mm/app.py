"""
NSE Market-Maker Desk — FastAPI service.

Daily cycle (IST, Mon–Fri):
  08:45  universe = your selected stocks (or the volatility screener's top N)
  09:00  PRE-OPEN: price discovery, gap check, radar warm-up (no quotes)
  09:15  continuous quoting (opening guard widens spreads to 09:20)
  15:15  unwind: only inventory-reducing quotes
  15:20  hard flatten → 15:30 close, flat overnight, day summary saved

Feeds (auto-selected):
  dhan   20-level order book WebSocket + NIFTY futures (needs Dhan client id + access token)
  yahoo  free last-price polling (fallback)
  sim    synthetic market (FEED=sim)

Controls (stock selection, start/stop, kill switch, Dhan token) are PIN-protected (CONTROL_PIN).
The service never sleeps: self-ping + GitHub Action ping.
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
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response

from . import clock as ck
from .dhan import DhanDepthFeed, ScripMaster
from .engine import CLOSE, OPEN, PREOPEN, Config, Engine
from .feeds import SimFeed, UA, YahooFeed, yahoo_daily
from .store import Store, days, decisions, events as ev_table, fills as fill_table, trades as trade_table
from .universe import atr_pct, fallback_universe, screen
from .markets import MARKETS, NSE, US, Market
from .feeds import AlphaVantageBookFeed, FinnhubFeed, TiingoIEXFeed, av_bidask

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("app")

FEED_MODE = os.getenv("FEED", "auto").lower()       # auto | dhan | yahoo | sim
SIM_SPEED = float(os.getenv("SIM_SPEED", "30"))
TOP_N = int(os.getenv("TOP_N", "8"))
EXECUTION = "PAPER"                                 # live broker orders not enabled in this build
MAX_SYMBOLS = 50                                    # Dhan 20-depth: 50 instruments per connection


def env_cfg() -> Config:
    c = Config()
    for k, v in c.to_dict().items():
        e = os.getenv("MM_" + k.upper())
        if e is not None:
            setattr(c, k, type(v)(e) if not isinstance(v, bool) else e.lower() in ("1", "true", "yes"))
    return c


class Desk:
    def __init__(self, market: Market = NSE, store: Store | None = None):
        self.M = market
        self.store = store or Store()
        self.cfg = env_cfg()
        self.engine = self._new_engine()
        self.scrips = ScripMaster()
        s = {k[len(self.kp):]: v for k, v in self.store.get_settings().items() if k.startswith(self.kp)} \
            if self.kp else {k: v for k, v in self.store.get_settings().items() if "." not in k}
        self.settings = {
            "auto_screen": s.get("auto_screen", True),
            "symbols": s.get("symbols", []),
            "running": s.get("running", True),
            "paused": s.get("paused", []),
            "dhan_client_id": s.get("dhan_client_id") or os.getenv("DHAN_CLIENT_ID", ""),
            "dhan_token": s.get("dhan_token") or os.getenv("DHAN_ACCESS_TOKEN", ""),
            "dhan_token_set_at": s.get("dhan_token_set_at"),
            "cfg": s.get("cfg", {}),
            "overrides": s.get("overrides", {}),
            "finnhub_token": s.get("finnhub_token") or os.getenv("FINNHUB_TOKEN", ""),
            "av_key": s.get("av_key") or os.getenv("ALPHAVANTAGE_API_KEY", ""),
            "tiingo_key": s.get("tiingo_key") or os.getenv("TIINGO_API_KEY", ""),
        }
        self._apply_cfg()
        self.universe: list = []
        self.day = self.today()
        self.phase = "STARTING"
        self.feed = None
        self.feed_name = "—"
        self.feed_note = ""
        self.last_tick_ts = 0.0
        self.ticks = 0
        self.sim_clock = self.M.PREOPEN - 60
        self.started = time.time()
        self.holiday = False
        self.reload = asyncio.Event()
        self.pending_state = None

    # ------------------------------------------------------------------ plumbing
    @property
    def kp(self) -> str:
        return "" if self.M.code == "NSE" else self.M.code + "."

    def now(self):
        return ck.now_tz(self.M.tz)

    def today(self) -> str:
        d = self.now().strftime("%Y-%m-%d")
        return d if self.M.code == "NSE" else f"{self.M.code}-{d}"

    def _new_engine(self):
        e = Engine(self.cfg, on_fill=self._on_fill, on_event=self._on_event, market=self.M)
        e.on_kill = self._on_kill
        e.on_trade = lambda tr: self.store.put(trade_table, {"day": self.day, "trade_id": tr["id"], **{k: v for k, v in tr.items() if k != "id"}})
        return e

    def _on_kill(self, why):
        self.settings["running"] = False
        self.save("running")

    def _apply_cfg(self):
        base = env_cfg()
        for k, v in self.M.cfg_defaults.items():
            if not os.getenv("MM_" + k.upper()):
                setattr(base, k, type(getattr(base, k))(v))
        for k, v in self.settings.get("cfg", {}).items():
            if hasattr(base, k):
                cur = getattr(base, k)
                setattr(base, k, (str(v).lower() in ("1", "true", "yes")) if isinstance(cur, bool) else type(cur)(v))
        self.cfg.__dict__.update(base.__dict__)

    def _on_fill(self, f):
        self.store.put(fill_table, {"day": self.day, **f.to_dict()})

    def _on_event(self, lvl, msg, clk):
        self.store.put(ev_table, {"day": self.day, "clock": clk, "lvl": lvl, "msg": msg})

    def clock(self) -> int:
        return int(self.sim_clock) if FEED_MODE == "sim" else ck.clock_seconds(self.now())

    def save(self, *keys):
        for k in keys:
            self.store.set_setting(self.kp + k, self.settings[k])

    def dhan_ready(self) -> bool:
        return bool(self.settings["dhan_client_id"] and self.settings["dhan_token"])

    def apply_flags(self):
        self.engine.enabled = bool(self.settings["running"])
        if self.engine.enabled:
            self.engine.killed = False
        paused = set(self.settings["paused"])
        ov = self.settings.get("overrides", {})
        for sym, b in self.engine.books.items():
            name = sym.replace(".NS", "")
            b.paused = name in paused or b.loss_hit
            self.engine.set_overrides(sym, ov.get(name, {}))

    # ------------------------------------------------------------------ handoff state (GitHub Actions chaining)
    BOOK_FIELDS = ["inv", "cash", "fees", "edge", "fills", "round_trips", "pulls", "widens", "max_abs_inv",
                   "prev_close", "preopen_px", "gap_pct", "last", "sigma_day", "clip", "loss_hit", "quote_msgs",
                   "secs", "secs_two", "last_buy", "last_sell", "lots", "realized", "trades_n", "wins"]

    def dump_state(self) -> dict:
        e = self.engine
        return {"day": self.day, "universe": self.universe, "notional": e.notional, "killed": e.killed,
                "desk_hist": list(e.desk_hist), "fill_log": list(e.fill_log), "events": list(e.events),
                "unwind_logged": e._unwind_logged, "trades": list(e.trades), "trade_id": e._trade_id,
                "books": {sym: {**{k: getattr(b, k) for k in self.BOOK_FIELDS}, "hist": list(b.hist),
                                "markouts": b.markouts} for sym, b in e.books.items()}}

    def load_state(self, st: dict) -> bool:
        """Restore an intraday engine snapshot (same trading day only)."""
        if not st or st.get("day") != self.today():
            return False
        self.universe = st["universe"]
        self.engine = self._new_engine()
        e = self.engine
        for sym, bs in st["books"].items():
            e.add(sym, bs.get("last") or 0.0, bs.get("sigma_day") or 0.0)
            b = e.books[sym]
            for k in self.BOOK_FIELDS:
                if k in bs:
                    v = bs[k]
                    setattr(b, k, tuple(v) if k in ("last_buy", "last_sell") else v)
            b.hist.extend(bs.get("hist", []))
            b.markouts = {int(k): v for k, v in bs.get("markouts", {}).items()}
        e.notional = st.get("notional", 0.0)
        e.killed = st.get("killed", False)
        e.desk_hist.extend(st.get("desk_hist", []))
        e.fill_log.extend(st.get("fill_log", []))
        e.events.extend(st.get("events", []))
        e._unwind_logged = st.get("unwind_logged", False)
        e.trades.extend(st.get("trades", []))
        e._trade_id = st.get("trade_id", 0)
        self.apply_flags()
        if e.killed:
            e.enabled = False
        e.event("INFO", "Resumed from hand-off snapshot (inventory and P&L carried over)")
        return True

    # ------------------------------------------------------------------ universe
    async def build_universe(self):
        manual = [s.upper().replace(".NS", "") for s in self.settings["symbols"]]
        rows = []
        if self.settings["auto_screen"] or not manual:
            try:
                rows = await screen(top_n=self.top_n, market=self.M, extra=manual)
                if not any(x["selected"] for x in rows):
                    raise RuntimeError("screener returned nothing")
            except Exception as e:
                log.warning("screener failed (%s)", e)
                rows = []
            cap = self.cfg.universe_max_price
            if cap > 0:   # price cap → re-rank eligible names
                for x in rows:
                    if x["close"] and x["close"] > cap:
                        x["eligible"] = False
                rows.sort(key=lambda x: (not x["eligible"], -(x["atr_pct"] or 0)))
                for i, x in enumerate(rows):
                    x["selected"] = x["eligible"] and i < self.top_n
            for x in rows:
                x["manual"] = x["name"] in manual
                if x["manual"]:
                    x["selected"] = True
        else:
            rows = await self._score(manual)
        if not rows:
            rows = [dict(r, manual=False) for r in fallback_universe(self.M)] if not manual else \
                [{"sym": s + self.M.yahoo_suffix, "name": s, "close": None, "atr": None, "atr_pct": None, "turnover_cr": None,
                  "eligible": True, "selected": True, "manual": True} for s in manual]
        self.universe = rows
        self.engine = self._new_engine()
        for x in rows:
            if x["selected"]:
                self.engine.add(x["sym"], x.get("close") or 0.0, x.get("atr") or 0.0)
        self.apply_flags()
        self.engine.event("INFO", f"{self.day}: universe = " + ", ".join(x["name"] for x in rows if x["selected"]))

    async def _score(self, names):
        async with httpx.AsyncClient(headers=UA) as c:
            res = await asyncio.gather(*(yahoo_daily(c, n + self.M.yahoo_suffix) for n in names))
        rows = []
        for n, d in zip(names, res):
            ap = atr = to = close = None
            if d and d["rows"]:
                ap, atr, to = atr_pct(d["rows"])
                close = d["rows"][-1][2]
            rows.append({"sym": n + self.M.yahoo_suffix, "name": n, "close": close, "atr": atr and round(atr, 2),
                         "atr_pct": ap and round(ap, 2), "turnover_cr": to and round(to / 1e7, 1),
                         "eligible": True, "selected": True, "manual": True})
        return rows

    # ------------------------------------------------------------------ feeds
    async def make_feed(self):
        syms = list(self.engine.books.keys())
        if self.M.code == "US":
            tk = self.settings.get("tiingo_key")
            if tk and FEED_MODE in ("auto", "tiingo"):
                return TiingoIEXFeed(tk, syms, threshold=int(os.getenv("TIINGO_THRESHOLD", "5")))
            avk = self.settings.get("av_key")
            if avk and FEED_MODE in ("auto", "alphavantage"):
                async with httpx.AsyncClient(headers=UA) as c:
                    probe, err = await av_bidask(c, avk, [s for s in syms[:5]] + ["SPY"])
                if probe:
                    return AlphaVantageBookFeed(avk, syms)
                self.engine.event("INFO", f"Alpha Vantage live order book unavailable ({err}) → using trade/price feed")
            tok = self.settings.get("finnhub_token")
            if tok and FEED_MODE in ("auto", "finnhub"):
                return FinnhubFeed(tok, syms)
            return YahooFeed(syms, poll_s=float(os.getenv("POLL_S", "3")), index_sym=self.M.index_symbol)
        if FEED_MODE in ("auto", "dhan") and self.dhan_ready():
            try:
                if not self.scrips.eq or time.time() - self.scrips.loaded_at > 12 * 3600:
                    await self.scrips.load()
                ids, missing = {}, []
                for s in syms:
                    v = self.scrips.eq.get(s.replace(".NS", ""))
                    if v:
                        ids[s] = v["id"]
                    else:
                        missing.append(s)
                if missing:
                    self.engine.event("INFO", "Not in Dhan instrument list: " + ", ".join(missing))
                fut = self.scrips.nifty_fut["id"] if self.scrips.nifty_fut else None
                if ids:
                    return DhanDepthFeed(self.settings["dhan_client_id"], self.settings["dhan_token"], ids, fut)
            except Exception as e:
                log.warning("dhan setup failed: %s — falling back to yahoo", e)
                self.engine.event("INFO", f"Dhan feed unavailable ({type(e).__name__}) → Yahoo fallback")
        return YahooFeed(syms, poll_s=float(os.getenv("POLL_S", "3")), index_sym=self.M.index_symbol)

    def handle(self, kind, sym, payload, ts, clk):
        self.ticks += 1
        self.last_tick_ts = ts
        if kind == "index":
            self.engine.on_index(ts, payload)
        elif kind == "book":
            bids, asks = payload
            self.engine.on_book(sym, bids, asks, clk, ts)
        else:
            self.engine.on_tick(sym, payload, clk, ts)

    # ------------------------------------------------------------------ live loop
    async def run_live(self):
        while True:
            now = self.now()
            clk = ck.clock_seconds(now)
            self.day = self.today()
            if not ck.is_weekday(now):
                self.phase = "WEEKEND"
                await self._idle(60)
                continue
            if clk < self.M.PREOPEN - 15 * 60:
                self.phase = "OVERNIGHT"
                await self._idle(30)
                continue
            if clk >= self.M.CLOSE + 60:
                self.phase = "CLOSED"
                await self._idle(60)
                continue
            self.phase = "SCREENING"
            self.holiday = False
            self.reload.clear()
            if not (self.pending_state and self.load_state(self.pending_state)):
                await self.build_universe()
            self.pending_state = None
            self.feed = await self.make_feed()
            self.feed_name = self.feed.name
            self.feed_note = self.feed.latency_note
            last_snap = last_hb = 0.0
            reloaded = False
            q: asyncio.Queue = asyncio.Queue(maxsize=50_000)
            pump = asyncio.create_task(pump_feed(self.feed.stream(), q))
            while True:
                try:
                    item = await asyncio.wait_for(q.get(), timeout=1.0)   # cancelling q.get() is safe
                except asyncio.TimeoutError:
                    item = None
                if item is StopAsyncIteration:
                    self.engine.event("INFO", "Feed ended unexpectedly → restarting it")
                    break
                clk = ck.clock_seconds(self.now())
                self.phase = self._phase(clk)
                if item is not None:
                    kind, sym, payload, ts = item
                    self.handle(kind, sym, payload, ts, clk)
                now_t = time.time()
                if now_t - last_hb >= 1.0:
                    last_hb = now_t
                    self.engine.heartbeat(clk, now_t)
                if now_t - last_snap > 5:
                    last_snap = now_t
                    self.snapshot_decisions()
                if self.feed_name == "yahoo" and clk >= self.M.OPEN + 300 and self.feed.last_mkt_time \
                        and not ck.same_day(self.feed.last_mkt_time, self.now()):
                    self.holiday = True
                    self.phase = "HOLIDAY"
                    self.engine.event("INFO", "No prints for today after the open → exchange holiday. Standing down.")
                    break
                if self.reload.is_set():
                    reloaded = True
                    break
                if clk >= self.M.CLOSE:
                    break
            if hasattr(self.feed, "stop"):
                self.feed.stop = True
            pump.cancel()
            if item is StopAsyncIteration and clk < self.M.CLOSE and not self.holiday:
                reloaded = True          # feed died mid-session → rebuild & reconnect
            if reloaded:
                self._carry_and_flatten()
                continue
            if not self.holiday:
                self.close_day()
            while ck.clock_seconds(self.now()) < self.M.CLOSE + 60 and self.today() == self.day:
                self.phase = "HOLIDAY" if self.holiday else "CLOSED"
                await asyncio.sleep(30)

    def _carry_and_flatten(self):
        for sym, b in self.engine.books.items():
            if b.inv:
                self.engine.flatten_now(sym, "universe change flatten")
        if self.engine.totals()["fills"]:
            self.close_day(partial=True)

    async def _idle(self, s):
        try:
            await asyncio.wait_for(self.reload.wait(), timeout=s)
        except asyncio.TimeoutError:
            pass
        self.reload.clear()

    # ------------------------------------------------------------------ sim loop
    async def run_sim(self):
        while True:
            self.day = self.today() + "-sim"
            self.reload.clear()
            await self.build_universe()
            seeds = {b.sym: (b.last or 100.0, b.sigma_day or 2.0) for b in self.engine.books.values()}
            feed = SimFeed(seeds, book=os.getenv("SIM_BOOK", "1") == "1" and self.M.code == "NSE",
                           idx_start=26000.0 if self.M.code == "NSE" else 6800.0)
            feed.tick_fn = self.M.tick
            self.feed_name, self.feed_note = "sim", f"Simulated ×{SIM_SPEED:g}"
            self.sim_clock = self.M.PREOPEN - 60
            last_snap = 0
            while self.sim_clock < self.M.CLOSE + 30 and not self.reload.is_set():
                self.sim_clock += 1
                clk = int(self.sim_clock)
                self.phase = self._phase(clk)
                for kind, sym, px, ts in feed.step(1.0):
                    self.handle(kind, sym, px, clk, clk)
                self.engine.heartbeat(clk, clk)
                if clk - last_snap >= 15:
                    last_snap = clk
                    self.snapshot_decisions()
                await asyncio.sleep(1.0 / SIM_SPEED)
            if self.reload.is_set():
                self._carry_and_flatten()
                continue
            self.close_day()
            self.phase = "CLOSED"
            await self._idle(20)

    # ------------------------------------------------------------------ records
    def snapshot_decisions(self):
        clk = self.clock()
        for b in self.engine.books.values():
            if not b.last:
                continue
            self.store.put(decisions, {"day": self.day, "ts": time.time(), "clock": clk, "sym": b.sym, "last": b.last,
                                       "bid": b.bid, "ask": b.ask, "inv_clips": b.inv / b.clip, "tox": b.tox,
                                       "flow_imb": b.flow_imb, "idx_z": b.idx_z, "skew": (b.r - b.last) if b.r else 0.0,
                                       "delta": b.delta, "state": b.state, "net": b.mtm()})

    def close_day(self, partial: bool = False):
        t = self.engine.totals()
        t["books"] = [{k: v for k, v in b.snapshot().items() if k != "depth"} for b in self.engine.books.values()]
        key = self.day + ("-part-" + ck.hms(self.clock()).replace(":", "") if partial else "")
        self.store.put(days, {"day": key, "summary": json.dumps(t)})
        self.engine.event("INFO", f"{'Segment' if partial else 'Day'} closed. Net ₹{t['net']:,.0f}, open positions {t['open_positions']}")

    def _phase(self, clk: int) -> str:
        M = self.M
        if clk < M.PREOPEN:
            return "PRE-MARKET"
        if clk < M.OPEN:
            return M.preopen_label
        if clk < M.GUARD_END:
            return "OPEN-GUARD"
        if clk < M.UNWIND:
            return "CONTINUOUS"
        if clk < M.FLATTEN:
            return "UNWIND"
        if clk < M.CLOSE:
            return "FLAT"
        return "CLOSED"

    @property
    def top_n(self) -> int:
        # US: trade every stock that passes the liquidity filter (feed-limited to 100)
        return int(os.getenv("TOP_N_" + self.M.code, TOP_N if self.M.code == "NSE" else 100))

    def market_info(self) -> dict:
        M = self.M
        return {"code": M.code, "name": M.name, "currency": M.currency, "locale": M.locale,
                "tz": str(M.tz), "index_label": M.index_label, "turnover_label": M.turnover_unit[1],
                "preopen_label": M.preopen_label,
                "sessions": {"pre": M.PREOPEN, "open": M.OPEN, "guard": M.GUARD_END, "unwind": M.UNWIND,
                             "flat": M.FLATTEN, "close": M.CLOSE}}

    def state(self, sel: str | None = None) -> dict:
        e = self.engine
        clk = self.clock()
        books = []
        for b in e.books.values():
            snap = b.snapshot()
            if b.sym != sel:
                snap.pop("depth", None)
            books.append(snap)
        f = self.feed
        cid = self.settings["dhan_client_id"]
        return {
            "server_time": self.now().isoformat(), "market": self.market_info(), "clock": clk, "clock_hms": ck.hms(clk),
            "phase": self.phase, "day": self.day, "feed": self.feed_name, "feed_note": self.feed_note,
            "feed_status": getattr(f, "status", "ok" if self.ticks else "waiting"),
            "execution": EXECUTION, "ticks": self.ticks,
            "last_tick_age_s": round(time.time() - self.last_tick_ts, 1) if self.last_tick_ts and FEED_MODE != "sim" else None,
            "uptime_s": int(time.time() - self.started), "store": self.store.kind,
            "totals": e.totals(), "books": books,
            "fills": list(e.fill_log)[:80], "trades": list(e.trades)[:150], "events": list(e.events)[:100],
            "universe": self.universe, "config": self.cfg.to_dict(), "desk_hist": list(e.desk_hist),
            "controls": {
                "auto_screen": self.settings["auto_screen"], "symbols": self.settings["symbols"],
                "running": self.settings["running"], "paused": self.settings["paused"],
                "dhan_connected": self.dhan_ready(), "dhan_client_id": (cid[:3] + "•••") if cid else "",
                "dhan_token_set_at": self.settings["dhan_token_set_at"], "finnhub_connected": bool(self.settings.get("finnhub_token")), "av_connected": bool(self.settings.get("av_key")), "tiingo_connected": bool(self.settings.get("tiingo_key")), "pin_required": bool(os.getenv("CONTROL_PIN")),
                "top_n": self.top_n, "max_symbols": MAX_SYMBOLS,
                "cfg_overrides": self.settings.get("cfg", {}), "stock_overrides": self.settings.get("overrides", {}),
            },
        }


DESKS: dict = {}
ENABLED = [m.strip().upper() for m in os.getenv("MARKETS", "NSE,US").split(",") if m.strip().upper() in MARKETS]


async def pump_feed(stream, q: asyncio.Queue):
    """Drive a feed's async generator in its own task so consumer timeouts never cancel it."""
    try:
        async for item in stream:
            if q.full():
                q.get_nowait()          # drop oldest rather than block the feed
            q.put_nowait(item)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log.warning("feed crashed: %s", e)
    finally:
        try:
            q.put_nowait(StopAsyncIteration)
        except Exception:
            pass


async def keep_awake():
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
    store = Store()
    tasks = [asyncio.create_task(keep_awake())]
    saved = {}
    sf = os.getenv("STATE_FILE")
    if sf and os.path.exists(sf):
        try:
            saved = json.load(open(sf))
            log.info("loaded hand-off state for %s", list(saved))
        except Exception as e:
            log.warning("state file unreadable: %s", e)
    for code in ENABLED:
        d = Desk(MARKETS[code], store)
        d.pending_state = saved.get(code)
        DESKS[code] = d
        tasks.append(asyncio.create_task(d.run_sim() if FEED_MODE == "sim" else d.run_live()))
    yield
    store.flush()
    if sf:
        try:
            snap = {k: d.dump_state() for k, d in DESKS.items() if d.engine.books}
            json.dump(snap, open(sf, "w"))
            log.info("saved hand-off state for %s", list(snap))
        except Exception as e:
            log.warning("state save failed: %s", e)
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


def D(request: Request) -> "Desk":
    code = "US" if request.url.path.startswith("/us/") else "NSE"
    return DESKS.get(code) or next(iter(DESKS.values()))


def _pin_ok(request: Request) -> bool:
    pin = os.getenv("CONTROL_PIN")
    return bool(pin) and secrets.compare_digest(request.headers.get("x-control-pin", ""), pin)


@app.get("/health")
async def health():
    return {"ok": True, "phases": {k: d.phase for k, d in DESKS.items()}, "ts": time.time()}


@app.get("/api/state")
@app.get("/us/api/state")
async def api_state(request: Request, sel: str | None = None):
    return JSONResponse(D(request).state(sel))


@app.get("/api/history")
@app.get("/us/api/history")
async def api_history(request: Request):
    d = D(request)
    return [h for h in d.store.history(60) if (h["day"].startswith(d.M.code + "-") if d.kp else h["day"][:1].isdigit())][:30]


@app.get("/api/book/{sym}")
@app.get("/us/api/book/{sym}")
async def api_book(request: Request, sym: str):
    b = D(request).engine.books.get(sym)
    return {"hist": list(b.hist) if b else []}


@app.get("/api/search")
@app.get("/us/api/search")
async def api_search(request: Request, q: str = ""):
    desk = D(request)
    if desk.M.code == "NSE" and desk.scrips.eq:
        return desk.scrips.search(q)
    ql = q.upper().strip()
    hits = [{"sym": s, "name": s, "id": None} for s in desk.M.candidates if ql and ql in s][:20]
    return hits or ([{"sym": ql, "name": "add as typed (verified at next connect)", "id": None}] if ql else [])


@app.post("/api/control")
@app.post("/us/api/control")
async def api_control(request: Request):
    if not _pin_ok(request):
        return JSONResponse({"ok": False, "error": "Wrong or missing control PIN"}, status_code=401)
    desk = D(request)
    body = await request.json()
    act = body.get("action")
    s = desk.settings
    if act == "set_symbols":
        syms = [x.upper().replace(".NS", "").strip() for x in body.get("symbols", []) if x and x.strip()]
        s["symbols"] = list(dict.fromkeys(syms))[:MAX_SYMBOLS]
        s["auto_screen"] = bool(body.get("auto_screen", s["auto_screen"]))
        desk.save("symbols", "auto_screen")
        desk.reload.set()
        msg = (f"Universe updated: {len(s['symbols'])} picked, screener {'ON' if s['auto_screen'] else 'OFF'}. "
               "Any position in a removed stock is flattened first.")
    elif act in ("start", "stop"):
        s["running"] = act == "start"
        desk.save("running")
        desk.apply_flags()
        msg = "Bot STARTED" if s["running"] else "Bot STOPPED: no new risk, open inventory worked out with reducing quotes"
    elif act in ("pause", "resume"):
        name = body.get("sym", "").upper().replace(".NS", "")
        p = set(s["paused"])
        if act == "pause":
            p.add(name)
        else:
            p.discard(name)
        s["paused"] = sorted(p)
        desk.save("paused")
        desk.apply_flags()
        msg = f"{name} {'paused' if act == 'pause' else 'resumed'}"
    elif act == "kill":
        s["running"] = False
        desk.save("running")
        desk.apply_flags()
        desk.engine.kill("manual KILL SWITCH")
        msg = "KILL SWITCH: quotes cancelled, all inventory flattened, bot stopped"
    elif act == "reset":
        # back to zero for today: P&L, trades, fills, events and the kill latch cleared; settings, symbols and keys kept
        s["running"] = False
        desk.save("running")
        desk.engine.reset_all()
        desk.apply_flags()
        msg = "RESET: P&L, trades and fills set to 0 and the kill switch cleared. Press Start to trade."
    elif act == "params":
        sym = (body.get("sym") or "").upper().replace(".NS", "")
        vals = {k: v for k, v in (body.get("values") or {}).items() if hasattr(desk.cfg, k)}
        if sym:
            ov = desk.settings.setdefault("overrides", {})
            ov[sym] = {k: v for k, v in vals.items() if v not in (None, "")}
            if not ov[sym]:
                ov.pop(sym)
            desk.save("overrides")
            msg = f"{sym} parameters updated: {ov.get(sym, 'reset to desk defaults')}"
        else:
            desk.settings["cfg"].update(vals)
            desk.save("cfg")
            desk._apply_cfg()
            msg = "Desk parameters updated: " + ", ".join(f"{k}={v}" for k, v in vals.items())
        desk.apply_flags()
    elif act == "dhan":
        cid = body.get("client_id", "").strip()
        tok = body.get("token", "").strip()
        if not tok:
            return JSONResponse({"ok": False, "error": "Access token is empty"}, status_code=400)
        if cid:
            s["dhan_client_id"] = cid
        s["dhan_token"] = tok
        s["dhan_token_set_at"] = desk.now().isoformat()
        desk.save("dhan_client_id", "dhan_token", "dhan_token_set_at")
        desk.reload.set()
        msg = "Dhan credentials saved: switching to the 20-level order-book feed"
    elif act == "tiingo":
        tok = body.get("token", "").strip()
        if not tok:
            return JSONResponse({"ok": False, "error": "Key is empty"}, status_code=400)
        s["tiingo_key"] = tok
        desk.save("tiingo_key")
        desk.reload.set()
        msg = "Tiingo key saved: connecting to the IEX real-time bid/ask + trades WebSocket"
    elif act == "alphavantage":
        tok = body.get("token", "").strip()
        if not tok:
            return JSONResponse({"ok": False, "error": "Key is empty"}, status_code=400)
        async with httpx.AsyncClient(headers=UA) as c:
            probe, err = await av_bidask(c, tok, ["SPY", "AAPL"])
        s["av_key"] = tok
        desk.save("av_key")
        desk.reload.set()
        msg = ("Alpha Vantage key saved: live bid/ask book for every ticker" if probe else
               f"Key saved, but live bid/ask isn't available on it ({err}). Desk keeps using the price feed.")
    elif act == "finnhub":
        tok = body.get("token", "").strip()
        if not tok:
            return JSONResponse({"ok": False, "error": "Token is empty"}, status_code=400)
        s["finnhub_token"] = tok
        desk.save("finnhub_token")
        desk.reload.set()
        msg = "Finnhub token saved: switching to the real-time trade WebSocket"
    else:
        return JSONResponse({"ok": False, "error": "unknown action"}, status_code=400)
    desk.engine.event("INFO", "CONTROL: " + msg)
    return {"ok": True, "msg": msg}


@app.get("/api/fills.csv")
@app.get("/us/api/fills.csv")
async def fills_csv(request: Request):
    desk = D(request)
    rows = desk.store.fills_for(desk.day) or list(desk.engine.fill_log)[::-1]
    cols = ["clock", "sym", "side", "qty", "px", "mid", "edge", "fee", "reason", "inv_after"]
    out = "time," + ",".join(cols[1:]) + "\n" + "\n".join(
        ",".join([ck.hms(r["clock"])] + [str(r[c]) for c in cols[1:]]) for r in rows)
    return PlainTextResponse(out, headers={"Content-Disposition": f"attachment; filename=fills-{desk.day}.csv"})


@app.get("/")
@app.get("/us/")
async def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-store"})


@app.get("/us")
async def us_redirect():
    return RedirectResponse("/us/")
