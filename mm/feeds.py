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
SPARK = "https://query1.finance.yahoo.com/v8/finance/spark"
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


async def yahoo_spark(client: httpx.AsyncClient, syms: List[str]) -> Dict[str, Tuple[float, float]]:
    """Batch last prices for up to 20 symbols in one request. Handles both spark response shapes."""
    out: Dict[str, Tuple[float, float]] = {}
    try:
        r = await client.get(SPARK, params={"symbols": ",".join(syms), "range": "1d", "interval": "1m"}, timeout=8)
        if r.status_code != 200:
            return out
        j = r.json()
        if isinstance(j, dict) and "spark" in j:                         # v7-style
            for res in j["spark"].get("result", []) or []:
                resp = (res.get("response") or [{}])[0]
                meta = resp.get("meta", {})
                px = meta.get("regularMarketPrice")
                if px:
                    out[res["symbol"]] = (float(px), float(meta.get("regularMarketTime") or time.time()))
        elif isinstance(j, dict):                                         # v8-style keyed by symbol
            for sym, d in j.items():
                if not isinstance(d, dict):
                    continue
                closes = [c for c in (d.get("close") or []) if c is not None]
                ts = [t for t in (d.get("timestamp") or []) if t is not None]
                if closes:
                    out[sym] = (float(closes[-1]), float(ts[-1]) if ts else time.time())
    except Exception as e:  # noqa
        log.debug("spark %s", e)
    return out


class YahooFeed:
    name = "yahoo"
    latency_note = "Polling, ~2–5 s"
    batch_ok = True

    def __init__(self, symbols: List[str], poll_s: float = 3.0, index_sym: str = INDEX_SYM):
        self.symbols = symbols
        self.index_sym = index_sym
        self.poll_s = poll_s
        self.last: Dict[str, float] = {}
        self.last_mkt_time: float = 0.0

    async def _poll(self, client, syms):
        """Small universes: one request per symbol. Large ones: batched spark requests, falling back
        to rate-limited per-symbol requests if the batch endpoint is unavailable."""
        if len(syms) > 15 and self.batch_ok:
            chunks = [syms[i:i + 20] for i in range(0, len(syms), 20)]
            got: Dict[str, Tuple[float, float]] = {}
            for part in await asyncio.gather(*(yahoo_spark(client, c) for c in chunks)):
                got.update(part)
            if len(got) >= len(syms) * 0.5:
                return [got.get(s) for s in syms]
            log.warning("yahoo spark returned %d/%d — switching to per-symbol polling", len(got), len(syms))
            self.batch_ok = False
        sem = asyncio.Semaphore(12)

        async def one(s):
            async with sem:
                return await yahoo_last(client, s)
        return await asyncio.gather(*(one(s) for s in syms))

    async def stream(self) -> AsyncIterator[Tick]:
        limits = httpx.Limits(max_connections=20, max_keepalive_connections=20)
        async with httpx.AsyncClient(headers=UA, limits=limits, http2=False) as client:
            while True:
                t0 = time.time()
                syms = self.symbols + [self.index_sym]
                res = await self._poll(client, syms)
                for s, v in zip(syms, res):
                    if not v:
                        continue
                    px, mt = v
                    self.last_mkt_time = max(self.last_mkt_time, mt)
                    if self.last.get(s) == px:
                        continue
                    self.last[s] = px
                    yield ("index" if s == self.index_sym else "stock", s, px, time.time())
                await asyncio.sleep(max(0.2, self.poll_s - (time.time() - t0)))


class SimFeed:
    """Synthetic NSE-like ticks. speed = simulated seconds per real second."""
    name = "sim"
    latency_note = "Simulated"

    def __init__(self, seeds: Dict[str, Tuple[float, float]], speed: float = 1.0, seed: int | None = None, book: bool = False, idx_start: float = 26000.0):
        self.book = book
        self.tick_fn = None
        # seeds: sym -> (price, sigma_day_rupees)
        self.rng = random.Random(seed)
        self.p = {s: v[0] for s, v in seeds.items()}
        self.v = dict(self.p)
        self.sig = {s: v[1] for s, v in seeds.items()}
        self.idx = idx_start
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
            tick = self.tick_fn(self.v[s]) if self.tick_fn else (0.01 if self.v[s] < 250 else 0.05 if self.v[s] <= 1000 else 0.10)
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
        self.idx += idx_move * self.idx / 26000 + self.idx * 0.009 / math.sqrt(session) * math.sqrt(dt) * self.rng.gauss(0, 1)
        out.append(("index", INDEX_SYM, round(self.idx, 2), time.time()))
        return out

    async def stream(self) -> AsyncIterator[Tick]:
        while True:
            for tk in self.step(1.0):
                yield tk
            await asyncio.sleep(1.0 / self.speed)


class FinnhubFeed:
    """Real-time US trades over Finnhub's WebSocket (free tier: up to 50 symbols).
    Event-driven last-trade prints; SPY prints feed the radar's index-speed input."""
    name = "finnhub-ws"
    latency_note = "Finnhub real-time trade WebSocket (event-driven)"
    URL = "wss://ws.finnhub.io"

    def __init__(self, token: str, symbols: List[str], index_proxy: str = "SPY"):
        self.token = token
        self.symbols = symbols[:49]
        self.index_proxy = index_proxy
        self.status = "init"
        self.stop = False
        self.last_mkt_time = 0.0
        self.msgs = 0

    async def stream(self) -> AsyncIterator[Tick]:
        import json as _json
        import websockets
        backoff = 1.0
        while not self.stop:
            try:
                self.status = "connecting"
                async with websockets.connect(f"{self.URL}?token={self.token}", ping_interval=20,
                                              ping_timeout=20, open_timeout=15) as ws:
                    for sym in self.symbols + [self.index_proxy]:
                        await ws.send(_json.dumps({"type": "subscribe", "symbol": sym}))
                    self.status = "connected"
                    backoff = 1.0
                    async for raw in ws:
                        if self.stop:
                            break
                        m = _json.loads(raw)
                        if m.get("type") != "trade":
                            if m.get("type") == "error":
                                self.status = "error: " + str(m.get("msg"))[:100]
                            continue
                        self.msgs += 1
                        last = {}
                        for d in m.get("data", []):
                            last[d["s"]] = (float(d["p"]), float(d["t"]) / 1000.0)
                        for sym, (px, t) in last.items():
                            self.last_mkt_time = max(self.last_mkt_time, t)
                            yield ("index" if sym == self.index_proxy else "stock", sym, px, t)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.status = f"error: {type(e).__name__}: {str(e)[:100]}"
                log.warning("finnhub feed error: %s — reconnecting in %.0fs", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(30.0, backoff * 2)


AV_URL = "https://www.alphavantage.co/query"


async def av_bidask(client: httpx.AsyncClient, key: str, syms: List[str]) -> Tuple[Dict[str, tuple], str]:
    """Alpha Vantage REALTIME_BULK_BID_ASK_PRICES (needs a plan with 'Realtime US Market Data').
    Returns ({sym: (bid, bid_sz, ask, ask_sz, ts)}, error_message)."""
    try:
        r = await client.get(AV_URL, params={"function": "REALTIME_BULK_BID_ASK_PRICES", "symbol": ",".join(syms[:100]),
                                             "entitlement": "realtime", "datatype": "json", "apikey": key}, timeout=10)
        j = r.json()
    except Exception as e:
        return {}, f"{type(e).__name__}"
    msg = j.get("message") or j.get("Information") or j.get("Note") or j.get("Error Message") or ""
    if "ARTIFICIAL" in msg or "premium" in msg.lower() and "sample" in msg.lower():
        return {}, "key has no real-time US bid/ask entitlement"
    out = {}
    for d in j.get("data", []) or []:
        try:
            b, a = float(d["bid_price"]), float(d["ask_price"])
            if b > 0 and a > 0 and a >= b:
                out[d["symbol"]] = (b, int(float(d.get("bid_size") or 1)), a, int(float(d.get("ask_size") or 1)), time.time())
        except Exception:
            continue
    return out, ("" if out else (msg[:120] or "no data"))


class AlphaVantageBookFeed:
    """Live top-of-book (best bid/ask + sizes) for every ticker, polled in bulk (100 symbols per call)."""
    name = "alphavantage-l1"
    latency_note = "Alpha Vantage real-time bid/ask (bulk, ~1–2 s)"

    def __init__(self, key: str, symbols: List[str], index_proxy: str = "SPY", poll_s: float = 1.5):
        self.key, self.symbols, self.index_proxy, self.poll_s = key, symbols, index_proxy, poll_s
        self.status, self.stop, self.last_mkt_time = "init", False, 0.0
        self.last: Dict[str, tuple] = {}

    async def stream(self) -> AsyncIterator[tuple]:
        syms = self.symbols + [self.index_proxy]
        chunks = [syms[i:i + 100] for i in range(0, len(syms), 100)]
        async with httpx.AsyncClient(headers=UA) as c:
            while not self.stop:
                t0 = time.time()
                res = await asyncio.gather(*(av_bidask(c, self.key, ch) for ch in chunks))
                got = {}
                errs = [e for _, e in res if e]
                for d, _ in res:
                    got.update(d)
                self.status = "connected" if got else ("error: " + (errs[0] if errs else "no data"))
                for sym, (b, bs, a, as_, ts) in got.items():
                    if self.last.get(sym) == (b, bs, a, as_):
                        continue
                    self.last[sym] = (b, bs, a, as_)
                    self.last_mkt_time = ts
                    if sym == self.index_proxy:
                        yield ("index", sym, (b * as_ + a * bs) / (bs + as_), ts)
                    else:
                        yield ("book", sym, ([(b, bs, 1)], [(a, as_, 1)]), ts)
                await asyncio.sleep(max(0.3, self.poll_s - (time.time() - t0)))


class TiingoIEXFeed:
    """Tiingo IEX firehose over WebSocket: real-time IEX top-of-book (bid/ask + sizes) and trades for
    every subscribed US ticker, event-driven. thresholdLevel 5 = all trades + major quote updates
    (0 = every quote update); both need the free IEX market-data agreement on the Tiingo account."""
    name = "tiingo-iex"
    latency_note = "Tiingo IEX WebSocket (event-driven, IEX top-of-book)"
    URL = "wss://api.tiingo.com/iex"

    def __init__(self, token: str, symbols: List[str], index_proxy: str = "SPY", threshold: int = 5):
        self.token, self.symbols, self.index_proxy, self.threshold = token, symbols, index_proxy, threshold
        self.status, self.stop, self.last_mkt_time = "init", False, 0.0
        self.quotes = 0
        self.book: Dict[str, list] = {}

    async def stream(self) -> AsyncIterator[tuple]:
        import json as _json
        import websockets
        backoff = 1.0
        while not self.stop:
            try:
                self.status = "connecting"
                async with websockets.connect(self.URL, ping_interval=20, ping_timeout=20, open_timeout=15,
                                              max_size=2 ** 22) as ws:
                    await ws.send(_json.dumps({"eventName": "subscribe", "authorization": self.token,
                                               "eventData": {"thresholdLevel": self.threshold,
                                                             "tickers": [s.lower() for s in self.symbols + [self.index_proxy]]}}))
                    self.status = "connected"
                    backoff = 1.0
                    async for raw in ws:
                        if self.stop:
                            break
                        m = _json.loads(raw)
                        mt = m.get("messageType")
                        if mt == "E" or (mt == "I" and m.get("response", {}).get("code", 200) >= 400):
                            self.status = "error: " + str(m.get("response", {}).get("message", m))[:120]
                            continue
                        if mt != "A":
                            continue
                        d = m.get("data") or []
                        if not d or not isinstance(d, list):
                            continue
                        if isinstance(d[0], str) and d[0] in ("Q", "T", "B") and len(d) > 9:
                            kind, ts = d[0], (d[2] or 0) / 1e9 or time.time()
                            sym = str(d[3]).upper()
                            self.last_mkt_time = ts
                            if kind == "Q" and d[5] and d[7]:
                                self.quotes += 1
                                self.status = "connected · quotes"
                                bid, bsz, ask, asz = float(d[5]), int(d[4] or 1), float(d[7]), int(d[8] or 1)
                                if sym == self.index_proxy:
                                    yield ("index", sym, (bid + ask) / 2, ts)
                                elif ask >= bid > 0:
                                    yield ("book", sym, ([(bid, bsz, 1)], [(ask, asz, 1)]), ts)
                            elif kind == "T" and d[9]:
                                px = float(d[9])
                                yield ("index" if sym == self.index_proxy else "stock", sym, px, ts)
                        elif len(d) >= 3 and isinstance(d[1], str):        # reference-price format (level 6)
                            sym, px = d[1].upper(), float(d[2])
                            self.last_mkt_time = time.time()
                            yield ("index" if sym == self.index_proxy else "stock", sym, px, time.time())
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.status = f"error: {type(e).__name__}: {str(e)[:100]}"
                log.warning("tiingo feed error: %s — reconnecting in %.0fs", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(30.0, backoff * 2)
