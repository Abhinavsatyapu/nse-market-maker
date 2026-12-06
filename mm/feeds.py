"""
Price feeds.

YahooFeed  – free, no key. Polls NSE last-traded prices (".NS") concurrently.
             Good enough for paper trading; NOT low latency (seconds, not micro-seconds).
SimFeed    – synthetic tick stream with informed "toxic" bursts. Used for tests/demo
             and when FEED=sim.
Live low-latency feeds (Dhan / Zerodha Kite / Upstox websocket order book) plug in
by implementing the same `stream()` async generator.
"""
from __future__ import annotations

import asyncio
import logging
import math
import random
import time
from typing import AsyncIterator, Dict, List, Optional, Tuple

import httpx

log = logging.getLogger("feeds")
YH = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
UA = {"User-Agent": "Mozilla/5.0 (compatible; nse-mm-paper/1.0)"}
INDEX_SYM = "^NSEI"

# (kind, symbol, price, epoch_seconds)
Tick = Tuple[str, str, float, float]


async def yahoo_last(client: httpx.AsyncClient, sym: str) -> Optional[Tuple[float, float]]:
    try:
        r = await client.get(YH.format(sym=sym), params={"interval": "1m", "range": "1d"}, timeout=6)
        if r.status_code != 200:
            return None
        meta = r.json()["chart"]["result"][0]["meta"]
        return float(meta["regularMarketPrice"]), float(meta.get("regularMarketTime") or time.time())
    except Exception as e:  # noqa
        log.debug("yahoo %s %s", sym, e)
        return None


async def yahoo_daily(client: httpx.AsyncClient, sym: str, days: str = "3mo") -> Optional[dict]:
    try:
        r = await client.get(YH.format(sym=sym), params={"interval": "1d", "range": days}, timeout=10)
        if r.status_code != 200:
            return None
        res = r.json()["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        rows = [(h, l, c, v) for h, l, c, v in zip(q["high"], q["low"], q["close"], q["volume"])
                if None not in (h, l, c, v)]
        return {"rows": rows, "meta": res["meta"]}
    except Exception as e:  # noqa
        log.debug("yahoo daily %s %s", sym, e)
        return None


class YahooFeed:
    name = "yahoo"
    latency_note = "Polling, ~2–5 s"

    def __init__(self, symbols: List[str], poll_s: float = 3.0):
        self.symbols = symbols
        self.poll_s = poll_s
        self.last: Dict[str, float] = {}
        self.last_mkt_time: float = 0.0

    async def stream(self) -> AsyncIterator[Tick]:
        limits = httpx.Limits(max_connections=20, max_keepalive_connections=20)
        async with httpx.AsyncClient(headers=UA, limits=limits, http2=False) as client:
            while True:
                t0 = time.time()
                syms = self.symbols + [INDEX_SYM]
                res = await asyncio.gather(*(yahoo_last(client, s) for s in syms))
                for s, v in zip(syms, res):
                    if not v:
                        continue
                    px, mt = v
                    self.last_mkt_time = max(self.last_mkt_time, mt)
                    if self.last.get(s) == px:
                        continue
                    self.last[s] = px
                    yield ("index" if s == INDEX_SYM else "stock", s, px, time.time())
                await asyncio.sleep(max(0.2, self.poll_s - (time.time() - t0)))


class SimFeed:
    """Synthetic NSE-like ticks. speed = simulated seconds per real second."""
    name = "sim"
    latency_note = "Simulated"

    def __init__(self, seeds: Dict[str, Tuple[float, float]], speed: float = 1.0, seed: int | None = None, book: bool = False):
        self.book = book
        # seeds: sym -> (price, sigma_day_rupees)
        self.rng = random.Random(seed)
        self.p = {s: v[0] for s, v in seeds.items()}
        self.v = dict(self.p)
        self.sig = {s: v[1] for s, v in seeds.items()}
        self.idx = 26000.0
        self.speed = speed
        self.inform: Dict[str, dict] = {}
        self.sim_clock: float | None = None

    def step(self, dt: float = 1.0) -> List[Tick]:
        out: List[Tick] = []
        session = 22500.0
        idx_move = 0.0
        for s in self.p:
            sig_s = self.sig[s] / math.sqrt(session) * math.sqrt(dt)
            inf = self.inform.get(s)
            if inf is None and self.rng.random() < dt / 1500:
                inf = self.inform[s] = {"dir": self.rng.choice([-1, 1]), "left": self.sig[s] * self.rng.uniform(.25, .6),
                                        "dur": self.rng.randint(25, 60), "t": 0, "lead": self.rng.randint(5, 12)}
            drift = 0.0
            if inf:
                inf["t"] += dt
                if inf["t"] < inf["lead"]:
                    idx_move += inf["dir"] * 2.0
                elif inf["t"] < inf["lead"] + inf["dur"]:
                    drift = inf["dir"] * inf["left"] / inf["dur"] * dt
                else:
                    del self.inform[s]
            self.v[s] += drift + sig_s * self.rng.gauss(0, 1)
            # trades print around value with bid/ask bounce
            tick = 0.01 if self.v[s] < 250 else 0.05 if self.v[s] <= 1000 else 0.10
            px = round(round((self.v[s] + self.rng.choice([-1, 1]) * tick * self.rng.choice([0.5, 1, 1.5])) / tick) * tick, 2)
            if self.rng.random() < 0.85:
                if self.book:
                    bb = round(round((self.v[s] - tick * self.rng.choice([0.5, 1.0])) / tick) * tick, 2)
                    ba = round(bb + tick * self.rng.choice([1, 1, 2]), 2)
                    inf = self.inform.get(s)
                    tilt = (inf["dir"] if inf else 0) * 0.6
                    base = max(1, int(50_000 / max(self.v[s], 1)))
                    bids = [(round(bb - i * tick, 2), int(base * (1 + i) * self.rng.uniform(.5, 2) * (1 + tilt)) + 1, self.rng.randint(1, 30)) for i in range(20)]
                    asks = [(round(ba + i * tick, 2), int(base * (1 + i) * self.rng.uniform(.5, 2) * (1 - tilt)) + 1, self.rng.randint(1, 30)) for i in range(20)]
                    out.append(("book", s, (bids, asks), time.time()))
                else:
                    out.append(("stock", s, px, time.time()))
        self.idx += idx_move + 26000 * 0.009 / math.sqrt(session) * math.sqrt(dt) * self.rng.gauss(0, 1)
        out.append(("index", INDEX_SYM, round(self.idx, 2), time.time()))
        return out

    async def stream(self) -> AsyncIterator[Tick]:
        while True:
            for tk in self.step(1.0):
                yield tk
            await asyncio.sleep(1.0 / self.speed)
