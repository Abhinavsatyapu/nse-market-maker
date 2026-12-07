"""
Market-making engine for NSE (paper execution).

Implements the five pillars from the reel:
  1. Quoting          – always two-sided (bid + ask) while conditions allow
  2. Spread capture   – earn the gap between bid and ask, no directional view
  3. Inventory skew   – Avellaneda–Stoikov reservation price + optimal spread
  4. Toxic-flow radar – signed trade-flow imbalance + index (futures proxy) velocity
                        -> widen, or cancel the side about to be run over
  5. Zero overnight   – unwind from 15:15, hard flatten 15:20, flat by 15:30

Indian-market conditions added on top of the reel:
  * NSE tick sizes by price band
  * Charges-aware minimum spread: never quote a spread that cannot pay
    STT/exchange/GST/stamp on a round trip (break-even + safety margin)
  * Fixed rupee notional per clip, hard inventory cap in clips
"""
from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass, field, replace
from typing import Callable, Deque, Dict, List, Optional

# ---------------------------------------------------------------- session clock (seconds since IST midnight)
from .markets import NSE, Market, nse_tick  # noqa: F401  (nse_tick re-exported for tests)

PREOPEN, OPEN, GUARD_END, GAP_RELEASE = NSE.PREOPEN, NSE.OPEN, NSE.GUARD_END, NSE.GAP_RELEASE
UNWIND, FLATTEN, CLOSE, SESSION = NSE.UNWIND, NSE.FLATTEN, NSE.CLOSE, NSE.SESSION


def hms_(sec: int) -> str:
    return f"{sec // 3600:02d}:{sec % 3600 // 60:02d}"


def clip_for(c: "Config", price: float) -> int:
    """Shares per quote: fixed shares (or money / price), never more than max_quote_notional / price."""
    q = int(c.clip_shares) if c.clip_shares > 0 else max(1, int(c.clip_notional // price)) if price else 1
    if c.max_quote_notional > 0 and price > 0:
        q = min(q, max(1, int(c.max_quote_notional // price)))
    return max(1, q)


def rnd_tick(x: float, t: float) -> float:
    return round(round(x / t) * t, 4)


@dataclass
class Config:
    clip_notional: float = 50_000.0     # money per quote (used when clip_shares = 0)
    clip_shares: int = 0                # fixed shares per quote (overrides clip_notional when > 0)
    max_quote_notional: float = 0.0     # cap on money per quote: shares = min(clip, this / price); 0 = no cap
    target_spread: float = 0.0          # absolute spread floor in price units (e.g. 0.10 = 10 cents); 0 = off
    universe_max_price: float = 0.0     # screener: skip stocks priced above this (0 = no cap)
    max_clips: int = 6                  # inventory cap, in clips, each side
    gamma_mult: float = 1.0             # A-S risk aversion multiplier
    skew_ticks_at_max: float = 6.0      # floor for γ calibration (ticks of skew at max inventory)
    skew_spreads_at_max: float = 2.0    # γ so skew at max inventory ≈ this many min-spreads
    refill_spreads: float = 1.0         # after a fill, next same-side quote ≥ this many spreads away
    refill_cooldown_s: int = 20
    vol_spread_mult: float = 2.0        # spread ≥ this × 1-minute σ (short-horizon adverse-selection buffer)
    fee_bps_per_side: float = 1.6       # est. intraday cash charges per side (set your broker's)
    edge_margin: float = 1.25           # min spread = break-even × margin
    widen_at: float = 0.45              # radar widen threshold
    pull_at: float = 0.70               # radar cancel-side threshold
    widen_mult: float = 2.0
    flow_window: int = 30               # ticks for signed-flow imbalance
    vel_window_s: float = 20.0          # seconds for index velocity
    trade_through: bool = True          # fill only if price trades THROUGH our quote (conservative)
    flatten_slip_ticks: int = 1
    open_guard_mult: float = 1.75       # widen spreads 09:15–09:20
    max_gap_pct: float = 3.0            # skip a stock until 09:30 if it gaps more than this
    max_gross_notional: float = 1_500_000.0  # desk-level gross inventory limit (₹)
    max_daily_loss: float = 25_000.0    # desk stop: flatten everything + stop if net P&L < −this
    max_symbol_loss: float = 7_500.0    # per-stock stop: flatten + pause that stock
    requote_ticks: int = 2              # hysteresis: only move a resting quote if target moved ≥ this (keeps order-to-trade low)

    def to_dict(self):
        return dict(self.__dict__)


@dataclass
class Fill:
    ts: float
    clock: int
    sym: str
    side: int          # +1 bought, -1 sold
    qty: int
    px: float
    mid: float
    edge: float
    fee: float
    reason: str        # QUOTE | FLATTEN
    inv_after: int

    def to_dict(self):
        return dict(self.__dict__)


@dataclass
class Book:
    sym: str
    sigma_day: float            # ₹ daily volatility (from screener ATR)
    last: float = 0.0
    tick: float = 0.05
    clip: int = 1
    inv: int = 0
    cash: float = 0.0
    fees: float = 0.0
    edge: float = 0.0
    fills: int = 0
    round_trips: int = 0
    bid: Optional[float] = None
    ask: Optional[float] = None
    state: str = "IDLE"
    tox: float = 0.0
    tox_side: int = 0
    flow_imb: float = 0.0
    idx_z: float = 0.0
    r: float = 0.0
    delta_pre: float = 0.0
    delta: float = 0.0
    gamma: float = 0.0
    tau: float = 0.0
    be_ticks: float = 0.0
    pulls: int = 0
    widens: int = 0
    max_abs_inv: int = 0
    prev_close: float = 0.0
    best_bid: float = 0.0
    best_ask: float = 0.0
    book_obi: Optional[float] = None
    depth_b: list = field(default_factory=list)
    depth_a: list = field(default_factory=list)
    paused: bool = False
    lots: list = field(default_factory=list)      # open FIFO lots: [signed_qty, px, clock, fee_per_share]
    realized: float = 0.0
    trades_n: int = 0
    wins: int = 0
    overrides: dict = field(default_factory=dict)
    quote_msgs: int = 0
    secs: int = 0
    secs_two: int = 0
    loss_hit: bool = False
    last_buy: tuple = (0, 0.0)
    last_sell: tuple = (0, 0.0)
    preopen_px: float = 0.0
    gap_pct: float = 0.0
    markouts: Dict[int, list] = field(default_factory=lambda: {5: [], 30: [], 60: []})
    pending: list = field(default_factory=list)
    signs: Deque[int] = field(default_factory=lambda: deque(maxlen=200))
    hist: Deque[list] = field(default_factory=lambda: deque(maxlen=1500))
    last_decision_us: float = 0.0

    def avg_px(self) -> float:
        q = sum(l[0] for l in self.lots)
        return sum(l[0] * l[1] for l in self.lots) / q if q else 0.0

    def unrealized(self) -> float:
        return sum(l[0] * (self.last - l[1]) - abs(l[0]) * l[3] for l in self.lots) if self.last else 0.0

    def mtm(self) -> float:
        return self.cash + self.inv * self.last - self.fees

    def snapshot(self) -> dict:
        return {
            "sym": self.sym, "last": self.last, "tick": self.tick, "clip": self.clip,
            "inv": self.inv, "inv_clips": round(self.inv / self.clip, 2) if self.clip else 0,
            "bid": self.bid, "ask": self.ask, "state": self.state,
            "tox": round(self.tox, 3), "tox_side": self.tox_side,
            "flow_imb": round(self.flow_imb, 3), "idx_z": round(self.idx_z, 2),
            "r": round(self.r, 4), "skew": round(self.r - self.last, 4) if self.last else 0,
            "delta": round(self.delta, 4), "gamma": self.gamma, "tau": round(self.tau, 4),
            "sigma_day": round(self.sigma_day, 3), "be_ticks": round(self.be_ticks, 2),
            "fills": self.fills, "round_trips": self.round_trips,
            "edge": round(self.edge, 2), "fees": round(self.fees, 2),
            "net": round(self.mtm(), 2), "gross": round(self.mtm() + self.fees, 2),
            "pulls": self.pulls, "widens": self.widens, "max_abs_inv": self.max_abs_inv,
            "decision_us": round(self.last_decision_us, 1),
            "prev_close": self.prev_close, "gap_pct": round(self.gap_pct, 2),
            "best_bid": self.best_bid, "best_ask": self.best_ask, "paused": self.paused,
            "realized": round(self.realized, 2), "unrealized": round(self.unrealized(), 2),
            "avg_px": round(self.avg_px(), 4) if self.inv else None, "trades": self.trades_n, "wins": self.wins,
            "bid_sz": self.depth_b[0][1] if self.depth_b else None, "ask_sz": self.depth_a[0][1] if self.depth_a else None,
            "overrides": self.overrides, "quote_msgs": self.quote_msgs, "loss_hit": self.loss_hit,
            "otr": round(self.quote_msgs / self.fills, 1) if self.fills else None,
            "uptime": round(self.secs_two / self.secs, 3) if self.secs else None,
            "book_obi": None if self.book_obi is None else round(self.book_obi, 3),
            "depth": {"bids": self.depth_b[:20], "asks": self.depth_a[:20]},
            "markout": {h: (round(sum(v) / len(v), 2) if v else None) for h, v in self.markouts.items()},
        }


class IndexLead:
    """Futures-speed proxy: velocity of the NIFTY index, z-scored (O(1) per update)."""

    def __init__(self, window_s: float = 20.0):
        self.window_s = window_s
        self.pts: Deque[tuple] = deque()
        self.rets: Deque[float] = deque(maxlen=300)
        self.ss = 0.0
        self.last_px = 0.0
        self.zval = 0.0

    def update(self, t: float, px: float):
        if px <= 0:
            return
        if self.last_px:
            r = px - self.last_px
            if len(self.rets) == self.rets.maxlen:
                self.ss -= self.rets[0] ** 2
            self.rets.append(r)
            self.ss += r * r
        self.last_px = px
        self.pts.append((t, px))
        while len(self.pts) > 2 and self.pts[1][0] <= t - self.window_s:
            self.pts.popleft()
        if len(self.rets) < 10 or self.pts[0][0] > t - self.window_s:
            self.zval = 0.0
            return
        sd = math.sqrt(max(self.ss, 0.0) / len(self.rets)) or 1e-9
        n = max(1, len(self.pts) - 1)
        self.zval = (px - self.pts[0][1]) / (sd * math.sqrt(n))

    def z(self, window_s: float = 0.0) -> float:
        return self.zval


class Engine:
    def __init__(self, cfg: Config, on_fill: Callable[[Fill], None] | None = None,
                 on_event: Callable[[str, str, int], None] | None = None, market: Market = NSE):
        self.cfg = cfg
        self.M = market
        self.books: Dict[str, Book] = {}
        self.index = IndexLead(cfg.vel_window_s)
        self.on_fill = on_fill or (lambda f: None)
        self.on_event = on_event or (lambda lvl, msg, clk: None)
        self.fill_log: Deque[dict] = deque(maxlen=400)
        self.events: Deque[dict] = deque(maxlen=400)
        self.clock = 0
        self._unwind_logged = False
        self.latency: Deque[float] = deque(maxlen=5000)
        self.enabled = True
        self.killed = False
        self.on_kill: Callable[[str], None] = lambda why: None
        self._cfg_cache: Dict[str, tuple] = {}
        self.desk_hist: Deque[list] = deque(maxlen=2000)
        self.trades: Deque[dict] = deque(maxlen=600)
        self.on_trade: Callable[[dict], None] = lambda t: None
        self._trade_id = 0
        self.notional = 0.0

    # ------------------------------------------------------------ setup
    def add(self, sym: str, price: float, sigma_day: float):
        b = Book(sym=sym, sigma_day=max(sigma_day or 0.0, (price or 0) * 0.004))
        self.books[sym] = b
        if price:
            self._init_price(b, price, sigma_day)

    def _init_price(self, b: Book, price: float, sigma_day: float = 0.0):
        b.last = price
        b.prev_close = b.prev_close or price
        b.tick = self.M.tick(price)
        c = self.cfg_for(b)
        b.clip = clip_for(c, price)
        if not b.sigma_day:
            b.sigma_day = sigma_day or price * 0.02   # unknown ATR → assume 2%/day until screener data exists

    def cfg_for(self, b: "Book") -> Config:
        if not b.overrides:
            return self.cfg
        key = repr(sorted(b.overrides.items())) + repr(sorted(self.cfg.to_dict().items()))
        hit = self._cfg_cache.get(b.sym)
        if hit and hit[0] == key:
            return hit[1]
        c = replace(self.cfg, **{k: type(getattr(self.cfg, k))(v) for k, v in b.overrides.items() if hasattr(self.cfg, k)})
        self._cfg_cache[b.sym] = (key, c)
        return c

    def set_overrides(self, sym: str, ov: dict):
        b = self.books.get(sym)
        if not b:
            return
        b.overrides = {k: v for k, v in ov.items() if hasattr(self.cfg, k) and v not in (None, "")}
        if b.last and b.inv == 0:
            c = self.cfg_for(b)
            b.clip = clip_for(c, b.last)

    def reset_all(self):
        """Operator reset to zero: today's P&L, trades, fills, events and the kill latch are cleared; settings kept."""
        self.reset_day()
        self.killed = False
        self._trade_id = 0
        for b in self.books.values():
            b.loss_hit = False
            b.quote_msgs = 0
            b.secs = b.secs_two = 0
            b.last_buy = b.last_sell = (0, 0.0)
            if b.last:
                b.clip = clip_for(self.cfg_for(b), b.last)

    def kill(self, why: str):
        """Desk stop: cancel all quotes, flatten every position, disable quoting."""
        self.enabled = False
        self.killed = True
        for sym in list(self.books):
            self.flatten_now(sym, "KILL flatten")
        self.event("LIMIT", "KILL: " + why)
        self.on_kill(why)

    def flatten_now(self, sym: str, reason: str = "manual"):
        b = self.books.get(sym)
        if b and b.inv:
            self._flatten(b, self.clock, time.time(), why=reason)
        if b:
            b.bid = b.ask = None

    def on_book(self, sym: str, bids: list, asks: list, clock: int, t: Optional[float] = None):
        """Process a full order-book update (20 levels each side: (price, qty, orders))."""
        b = self.books.get(sym)
        if b is None or not bids or not asks:
            return
        t0 = time.perf_counter()
        self.clock = clock
        t = t if t is not None else time.time()
        bb, bq = bids[0][0], bids[0][1]
        ba, aq = asks[0][0], asks[0][1]
        if not b.last:
            self._init_price(b, (bb + ba) / 2)
        # paper fills from the book: our level is crossed by the opposite side, or swept away
        if self.M.OPEN <= clock < self.M.FLATTEN:
            if b.bid is not None and (ba <= b.bid or bb < b.bid):
                self._fill(b, +1, b.clip, b.bid, "QUOTE", clock, t)
            if b.ask is not None and (bb >= b.ask or ba > b.ask):
                self._fill(b, -1, b.clip, b.ask, "QUOTE", clock, t)
        b.best_bid, b.best_ask = bb, ba
        b.depth_b = [list(x) for x in bids[:20]]
        b.depth_a = [list(x) for x in asks[:20]]
        sb = sum(x[1] for x in bids[:5])
        sa = sum(x[1] for x in asks[:5])
        b.book_obi = (sb - sa) / (sb + sa) if sb + sa else 0.0
        micro = (bb * aq + ba * bq) / (bq + aq) if bq + aq else (bb + ba) / 2
        self._price_update(b, micro, clock)
        if clock >= self.M.FLATTEN and b.inv != 0:
            self._flatten(b, clock, t)
        self._quote(b, clock)
        b.last_decision_us = (time.perf_counter() - t0) * 1e6
        self.latency.append(b.last_decision_us)
        self._record(b, clock)

    def _price_update(self, b: Book, px: float, clock: int):
        prev = b.last
        if self.M.PREOPEN <= clock < self.M.OPEN:
            b.preopen_px = px
            if b.prev_close:
                b.gap_pct = (px / b.prev_close - 1) * 100
        elif clock >= self.M.OPEN and b.preopen_px == 0.0 and b.prev_close:
            b.preopen_px = px
            b.gap_pct = (px / b.prev_close - 1) * 100
        b.last = px
        b.tick = self.M.tick(px)
        if prev and px != prev:
            b.signs.append(1 if px > prev else -1)
        self._markouts(b, px, clock)

    def _markouts(self, b: Book, px: float, clock: int):
        if not b.pending:
            return
        keep = []
        for (c0, side, fpx, done) in b.pending:
            for h in (5, 30, 60):
                if h not in done and clock - c0 >= h:
                    b.markouts[h].append(side * (px - fpx) / b.tick)
                    done.add(h)
            if len(done) < 3:
                keep.append((c0, side, fpx, done))
        b.pending = keep

    def _record(self, b: Book, clock: int):
        if not b.hist or clock - b.hist[-1][0] >= 15:
            b.hist.append([clock, b.last, b.bid, b.ask, round(b.inv / b.clip, 2), round(b.mtm(), 2)])
        if not self.desk_hist or clock - self.desk_hist[-1][0] >= 15:
            bs = self.books.values()
            self.desk_hist.append([clock, round(sum(x.mtm() for x in bs), 2), round(sum(x.edge for x in bs), 2),
                                   round(sum(abs(x.inv) * x.last for x in bs), 2)])

    def reset_day(self):
        for b in self.books.values():
            b.inv = b.fills = b.round_trips = b.pulls = b.widens = b.max_abs_inv = 0
            b.cash = b.fees = b.edge = 0.0
            b.bid = b.ask = None
            b.state = "IDLE"
            b.signs.clear()
            b.hist.clear()
            b.prev_close = b.last or b.prev_close
            b.preopen_px = 0.0
            b.gap_pct = 0.0
            b.markouts = {5: [], 30: [], 60: []}
            b.pending = []
            b.lots, b.realized, b.trades_n, b.wins = [], 0.0, 0, 0
        self.fill_log.clear()
        self.events.clear()
        self._unwind_logged = False
        self.latency.clear()
        self.desk_hist.clear()
        self.trades.clear()
        self.notional = 0.0

    def event(self, lvl: str, msg: str):
        e = {"clock": self.clock, "lvl": lvl, "msg": msg}
        self.events.appendleft(e)
        self.on_event(lvl, msg, self.clock)

    # ------------------------------------------------------------ core
    def on_index(self, t: float, px: float):
        self.index.update(t, px)

    def on_tick(self, sym: str, px: float, clock: int, t: Optional[float] = None):
        """Process one trade/LTP update. clock = seconds since IST midnight."""
        b = self.books.get(sym)
        if b is None or px <= 0:
            return
        t0 = time.perf_counter()
        self.clock = clock
        t = t if t is not None else time.time()
        prev = b.last

        # 0) pre-open: discover price & gap, no trading
        if self.M.PREOPEN <= clock < self.M.OPEN:
            b.preopen_px = px
            if b.prev_close:
                b.gap_pct = (px / b.prev_close - 1) * 100
        elif clock >= self.M.OPEN and b.preopen_px == 0.0 and b.prev_close:
            b.preopen_px = px
            b.gap_pct = (px / b.prev_close - 1) * 100
        # markouts: P&L per share of each fill N seconds later (adverse-selection meter)
        if b.pending:
            keep = []
            for (c0, side, fpx, done) in b.pending:
                for h in (5, 30, 60):
                    if h not in done and clock - c0 >= h:
                        b.markouts[h].append(side * (px - fpx) / b.tick)
                        done.add(h)
                if len(done) < 3:
                    keep.append((c0, side, fpx, done))
            b.pending = keep
        # 1) paper fills against resting quotes (price trades through our level)
        if self.M.OPEN <= clock < self.M.FLATTEN:
            self._match(b, px, clock, t)

        b.last = px
        b.tick = self.M.tick(px)
        if prev and px != prev:
            b.signs.append(1 if px > prev else -1)

        # 2) zero-overnight rule
        if clock >= self.M.FLATTEN and b.inv != 0:
            self._flatten(b, clock, t)

        # 3) requote
        self._quote(b, clock)
        b.last_decision_us = (time.perf_counter() - t0) * 1e6
        self.latency.append(b.last_decision_us)
        if not b.hist or clock - b.hist[-1][0] >= 15:
            b.hist.append([clock, px, b.bid, b.ask, round(b.inv / b.clip, 2), round(b.mtm(), 2)])
        if not self.desk_hist or clock - self.desk_hist[-1][0] >= 15:
            bs = self.books.values()
            self.desk_hist.append([clock, round(sum(x.mtm() for x in bs), 2), round(sum(x.edge for x in bs), 2),
                                   round(sum(abs(x.inv) * x.last for x in bs), 2)])

    def heartbeat(self, clock: int, t: Optional[float] = None):
        """Clock-driven requote (phase changes, stale quotes, 15:20 flatten) even if a stock didn't trade."""
        self.clock = clock
        t = t if t is not None else time.time()
        for b in self.books.values():
            if clock >= self.M.FLATTEN and b.inv != 0:
                self._flatten(b, clock, t)
            self._quote(b, clock)
            if self.M.OPEN <= clock < self.M.UNWIND and b.last and not b.paused and self.enabled:
                b.secs += 1
                if b.bid is not None and b.ask is not None:
                    b.secs_two += 1
            lim = self.cfg_for(b).max_symbol_loss
            if not b.loss_hit and b.mtm() < -lim:
                b.loss_hit = True
                b.paused = True
                self.flatten_now(b.sym, "stock loss limit flatten")
                self.event("LIMIT", f"{b.sym} hit stock loss limit ₹{lim:,.0f} → flattened and paused for the day")
        if not self.killed and self.books:
            net = sum(x.mtm() for x in self.books.values())
            if net < -self.cfg.max_daily_loss:
                self.kill(f"desk daily loss limit ₹{self.cfg.max_daily_loss:,.0f} breached (net ₹{net:,.0f})")

    def _match(self, b: Book, px: float, clock: int, t: float):
        tt = self.cfg.trade_through
        if b.bid is not None and (px < b.bid if tt else px <= b.bid):
            self._fill(b, +1, b.clip, b.bid, "QUOTE", clock, t)
        if b.ask is not None and (px > b.ask if tt else px >= b.ask):
            self._fill(b, -1, b.clip, b.ask, "QUOTE", clock, t)

    def _fill(self, b: Book, side: int, qty: int, px: float, reason: str, clock: int, t: float):
        mid = b.last
        b.inv += side * qty
        b.cash -= side * px * qty
        fee = px * qty * self.cfg.fee_bps_per_side / 1e4
        b.fees += fee
        edge = (mid - px if side > 0 else px - mid) * qty
        b.edge += edge
        realized = self._match_lots(b, side, qty, px, fee / qty if qty else 0.0, clock, reason)
        b.fills += 1
        self.notional += px * qty
        if b.inv == 0:
            b.round_trips += 1
        if reason == "QUOTE":
            b.pending.append((clock, side, px, set()))
            if side > 0:
                b.last_buy = (clock, px)
            else:
                b.last_sell = (clock, px)
        b.max_abs_inv = max(b.max_abs_inv, abs(b.inv))
        f = Fill(ts=t, clock=clock, sym=b.sym, side=side, qty=qty, px=round(px, 4), mid=round(mid, 4),
                 edge=round(edge, 2), fee=round(fee, 2), reason=reason, inv_after=b.inv)
        fd = f.to_dict()
        fd["realized"] = round(realized, 2) if realized is not None else None
        self.fill_log.appendleft(fd)
        self.on_fill(f)
        # a filled quote is consumed; it will be re-posted on requote
        if side > 0:
            b.bid = None
        else:
            b.ask = None

    def _match_lots(self, b: Book, side: int, qty: int, px: float, fee_ps: float, clock: int, reason: str):
        """FIFO round-trip matching → closed trades with entry/exit/net P&L. Returns realized net P&L of this fill."""
        remaining, realized_total, closed_any = qty, 0.0, False
        while remaining and b.lots and (b.lots[0][0] > 0) != (side > 0):
            lot = b.lots[0]
            q = min(remaining, abs(lot[0]))
            direction = 1 if lot[0] > 0 else -1
            gross = direction * (px - lot[1]) * q
            fees = (lot[3] + fee_ps) * q
            net = gross - fees
            self._trade_id += 1
            tr = {"id": self._trade_id, "sym": b.sym, "side": "LONG" if direction > 0 else "SHORT", "qty": q,
                  "entry_px": round(lot[1], 4), "entry_clock": lot[2], "exit_px": round(px, 4), "exit_clock": clock,
                  "hold_s": clock - lot[2], "gross": round(gross, 2), "fees": round(fees, 2), "net": round(net, 2),
                  "ret_bps": round(direction * (px / lot[1] - 1) * 1e4, 2) if lot[1] else 0.0, "exit_reason": reason}
            self.trades.appendleft(tr)
            self.on_trade(tr)
            b.realized += net
            b.trades_n += 1
            b.wins += net > 0
            realized_total += net
            closed_any = True
            lot[0] -= direction * q
            remaining -= q
            if lot[0] == 0:
                b.lots.pop(0)
        if remaining:
            b.lots.append([side * remaining, px, clock, fee_ps])
        return realized_total if closed_any else None

    def _flatten(self, b: Book, clock: int, t: float, why: str = "hard flatten"):
        side = -1 if b.inv > 0 else 1
        if b.best_bid and b.best_ask:
            px = b.best_ask if side > 0 else b.best_bid          # cross the spread at the touch
        else:
            px = b.last + side * self.cfg.flatten_slip_ticks * b.tick
        qty = abs(b.inv)
        self._fill(b, side, qty, px, "FLATTEN", clock, t)
        self.event("UNWIND", f"{b.sym} {why}: {'bought' if side > 0 else 'sold'} {qty} @ {px:.2f} → inventory 0")

    def _radar(self, b: Book):
        s = list(b.signs)[-self.cfg.flow_window:]
        trade_flow = (sum(s) / len(s)) if len(s) >= 5 else 0.0
        b.flow_imb = trade_flow if b.book_obi is None else 0.6 * b.book_obi + 0.4 * trade_flow
        b.idx_z = self.index.z(self.cfg.vel_window_s)
        zn = min(1.0, abs(b.idx_z) / 3.0)
        b.tox = min(1.0, 0.6 * abs(b.flow_imb) + 0.4 * zn)
        dir_sig = 0.6 * b.flow_imb + 0.4 * (1 if b.idx_z > 0 else -1) * zn
        b.tox_side = 1 if dir_sig > 0 else -1     # +1 = buyers aggressive → my ASK is in danger

    def _quote(self, b: Book, clock: int):
        cfg = self.cfg_for(b)
        prev_state = b.state
        if clock < self.M.PREOPEN or clock >= self.M.CLOSE:
            b.bid = b.ask = None
            b.state = "CLOSED"
            return
        if clock < self.M.OPEN:
            self._radar(b)
            b.bid = b.ask = None
            b.state = "PRE-OPEN"
            b.r = b.last
            return
        self._radar(b)
        if (b.paused or not self.enabled) and b.inv == 0:
            b.bid = b.ask = None
            b.state = "PAUSED"
            return
        tick, s = b.tick, b.last
        b.tau = max(0.0, (self.M.CLOSE - clock) / self.M.SESSION)
        sig2 = b.sigma_day ** 2
        be = 2.0 * s * cfg.fee_bps_per_side / 1e4
        sig_1m = b.sigma_day / math.sqrt(self.M.SESSION / 60)
        min_spread = max(be * cfg.edge_margin, cfg.vol_spread_mult * sig_1m, cfg.target_spread, tick)
        skew_target = max(cfg.skew_ticks_at_max * tick, cfg.skew_spreads_at_max * min_spread)
        gamma0 = skew_target / (cfg.max_clips * sig2)
        g = gamma0 * cfg.gamma_mult
        b.gamma = g
        q = b.inv / b.clip
        k = 2.0 / tick
        r = s - q * g * sig2 * b.tau
        delta = g * sig2 * b.tau + (2.0 / g) * math.log(1.0 + g / k)

        # Indian condition: spread must pay charges on a round trip
        b.be_ticks = be / tick
        delta = max(delta, min_spread)

        state = "QUOTING"
        if clock < self.M.GUARD_END:
            delta *= cfg.open_guard_mult
            state = "OPEN-GUARD"
        if b.tox > cfg.widen_at:
            delta *= cfg.widen_mult
            state = "WIDENED"
        b.delta_pre = delta
        bid = rnd_tick(r - delta / 2, tick)
        ask = rnd_tick(r + delta / 2, tick)
        if ask - bid < tick:
            ask = rnd_tick(bid + tick, tick)
        # never cross the last trade
        bid = min(bid, rnd_tick(s - tick, tick)) if q <= 0 else bid
        ask = max(ask, rnd_tick(s + tick, tick)) if q >= 0 else ask
        if b.best_bid and b.best_ask:
            bid = min(bid, rnd_tick(b.best_ask - tick, tick))
            ask = max(ask, rnd_tick(b.best_bid + tick, tick))
        # refill distance: don't buy again within a spread of the last buy (ladder, don't chase)
        gap = cfg.refill_spreads * delta
        if b.inv > 0 and clock - b.last_buy[0] < cfg.refill_cooldown_s:
            bid = min(bid, rnd_tick(b.last_buy[1] - gap, tick))
        if b.inv < 0 and clock - b.last_sell[0] < cfg.refill_cooldown_s:
            ask = max(ask, rnd_tick(b.last_sell[1] + gap, tick))
        qb, qa = q < cfg.max_clips, q > -cfg.max_clips
        # desk gross limit: only risk-reducing quotes when breached
        gross = sum(abs(x.inv) * x.last for x in self.books.values())
        if gross >= cfg.max_gross_notional:
            qb, qa = qb and b.inv < 0, qa and b.inv > 0
            state = "LIMIT"
        if abs(b.gap_pct) > cfg.max_gap_pct and clock < self.M.GAP_RELEASE and b.inv == 0:
            qb = qa = False
            state = "GAP-HOLD"
        if b.tox > cfg.pull_at:
            if b.tox_side > 0:
                qa = False
            else:
                qb = False
            state = "PULLED"
        if b.paused or not self.enabled:
            qb, qa = qb and b.inv < 0, qa and b.inv > 0
            state = "PAUSING"
        if clock >= self.M.UNWIND:
            state = "UNWIND" if b.inv else "FLAT"
            qb = qb and b.inv < 0
            qa = qa and b.inv > 0
        b.r, b.delta = r, delta
        nb, na = (bid if qb else None), (ask if qa else None)
        h = cfg.requote_ticks * tick - 1e-9
        bb_, ba_ = b.best_bid or (s - tick), b.best_ask or (s + tick)
        if nb is not None and b.bid is not None and abs(nb - b.bid) < h and b.bid < ba_ and state == prev_state:
            nb = b.bid
        if na is not None and b.ask is not None and abs(na - b.ask) < h and b.ask > bb_ and state == prev_state:
            na = b.ask
        b.quote_msgs += (nb != b.bid) + (na != b.ask)
        b.bid, b.ask = nb, na
        b.state = state
        if state != prev_state:
            if state == "PULLED":
                b.pulls += 1
                self.event("CANCEL", f"{b.sym} radar {b.tox:.2f} → cancel {'ASK' if b.tox_side > 0 else 'BID'} "
                                     f"(flow {b.flow_imb:+.2f}, NIFTY z {b.idx_z:+.1f})")
            elif state == "GAP-HOLD":
                self.event("GAP", f"{b.sym} gapped {b.gap_pct:+.1f}% vs prev close → not quoting until 09:30")
            elif state == "LIMIT":
                self.event("LIMIT", f"Desk gross limit ₹{cfg.max_gross_notional:,.0f} hit → risk-reducing quotes only")
            elif state == "WIDENED" and prev_state == "QUOTING":
                b.widens += 1
                self.event("WIDEN", f"{b.sym} radar {b.tox:.2f} → spread ×{cfg.widen_mult}")
        if clock >= self.M.UNWIND and not self._unwind_logged:
            self._unwind_logged = True
            self.event("UNWIND", f"{hms_(self.M.UNWIND)} unwind mode: quoting only the inventory-reducing side")

    # ------------------------------------------------------------ reporting
    def totals(self) -> dict:
        bs = list(self.books.values())
        net = sum(b.mtm() for b in bs)
        fees = sum(b.fees for b in bs)
        edge = sum(b.edge for b in bs)
        return {
            "net": round(net, 2), "gross": round(net + fees, 2), "fees": round(fees, 2),
            "edge": round(edge, 2), "inventory_pnl": round(net + fees - edge, 2),
            "fills": sum(b.fills for b in bs), "round_trips": sum(b.round_trips for b in bs),
            "gross_inventory": round(sum(abs(b.inv) * b.last for b in bs), 2),
            "open_positions": sum(1 for b in bs if b.inv),
            "pulls": sum(b.pulls for b in bs), "widens": sum(b.widens for b in bs),
            "two_sided": sum(1 for b in bs if b.bid is not None and b.ask is not None),
            "n": len(bs),
            "latency_us": self.lat_stats(),
            "markout_ticks": {h: self._avg([m for b in bs for m in b.markouts[h]]) for h in (5, 30, 60)},
            "long_notional": round(sum(b.inv * b.last for b in bs if b.inv > 0), 2),
            "short_notional": round(sum(-b.inv * b.last for b in bs if b.inv < 0), 2),
            "var95_1m": round(self.var95(), 2),
            "limit_util": round(sum(abs(b.inv) * b.last for b in bs) / self.cfg.max_gross_notional, 4),
            "volume": round(self.notional, 2),
            "max_drawdown": round(self.max_dd(), 2),
            "quote_msgs": sum(b.quote_msgs for b in bs),
            "otr": round(sum(b.quote_msgs for b in bs) / sum(b.fills for b in bs), 1) if sum(b.fills for b in bs) else None,
            "uptime": round(sum(b.secs_two for b in bs) / max(1, sum(b.secs for b in bs)), 3),
            "killed": self.killed,
            "realized": round(sum(b.realized for b in bs), 2),
            "unrealized": round(sum(b.unrealized() for b in bs), 2),
            "trades": sum(b.trades_n for b in bs), "wins": sum(b.wins for b in bs),
            "loss_util": round(max(0.0, -net) / self.cfg.max_daily_loss, 4) if self.cfg.max_daily_loss else 0.0,
            "win_stocks": sum(1 for b in bs if b.mtm() > 0), "loss_stocks": sum(1 for b in bs if b.mtm() < 0),
        }

    def max_dd(self) -> float:
        peak, dd = 0.0, 0.0
        for row in self.desk_hist:
            peak = max(peak, row[1])
            dd = max(dd, peak - row[1])
        return dd

    @staticmethod
    def _avg(v):
        return round(sum(v) / len(v), 3) if v else None

    def lat_stats(self):
        v = sorted(self.latency)
        if not v:
            return {"p50": None, "p99": None, "max": None}
        return {"p50": round(v[len(v) // 2], 1), "p99": round(v[min(len(v) - 1, int(len(v) * .99))], 1),
                "max": round(v[-1], 1)}

    def var95(self) -> float:
        """Parametric 1-minute 95% VaR of current inventory (independent names, conservative-ish)."""
        var2 = 0.0
        for b in self.books.values():
            sig_min = b.sigma_day / math.sqrt(self.M.SESSION / 60)
            var2 += (b.inv * sig_min) ** 2
        return 1.645 * math.sqrt(var2)
