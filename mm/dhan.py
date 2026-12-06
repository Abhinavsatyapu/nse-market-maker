"""
Dhan (DhanHQ v2) low-latency order-book feed.

* 20-level market depth over WebSocket (wss://depth-api-feed.dhan.co/twentydepth),
  NSE equity + NSE F&O, up to 50 instruments per connection. Free with Dhan's Trading API.
* Binary packets (little-endian), per the official DhanHQ-py client:
    header  <hBBiI : msg_length, feed_code, exchange_segment, security_id, seq/rows
    body    20 × <dII : price(float64), quantity(uint32), orders(uint32)
    feed_code 41 = bid side, 51 = ask side, 50 = server disconnect
* NIFTY current-month future is subscribed too — the "futures speed" input of the radar.

Credentials: DHAN_CLIENT_ID + DHAN_ACCESS_TOKEN (env) or set from the dashboard.
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import struct
import time
from datetime import date, datetime
from typing import AsyncIterator, Dict, List, Optional, Tuple

import httpx

log = logging.getLogger("dhan")

DEPTH_WSS = "wss://depth-api-feed.dhan.co/twentydepth"
SCRIP_CSV = "https://images.dhan.co/api-data/api-scrip-master.csv"
HDR = struct.Struct("<hBBiI")
LVL = struct.Struct("<dII")
SEG_NAME = {1: "NSE_EQ", 2: "NSE_FNO"}
SEG_CODE = {"NSE_EQ": 1, "NSE_FNO": 2}


# --------------------------------------------------------------------------- packet parsing
def parse_packets(data: bytes) -> List[Tuple[int, int, int, list]]:
    """Return [(feed_code, segment, security_id, [(price, qty, orders)...])] from one WS message."""
    out = []
    off = 0
    n = len(data)
    while off + HDR.size <= n:
        length, code, seg, sec, _ = HDR.unpack_from(data, off)
        if length <= 0 or off + length > n:
            break
        if code in (41, 51):
            levels = []
            p = off + HDR.size
            end = off + length
            while p + LVL.size <= end and len(levels) < 20:
                px, qty, orders = LVL.unpack_from(data, p)
                if px > 0 and qty > 0:
                    levels.append((px, qty, orders))
                p += LVL.size
            out.append((code, seg, sec, levels))
        elif code == 50:
            out.append((50, seg, sec, []))
        off += length
    return out


def build_packet(code: int, seg: int, sec: int, levels: list) -> bytes:
    """Test helper: build a Dhan-format depth packet."""
    body = b"".join(LVL.pack(p, q, o) for p, q, o in levels)
    body += LVL.pack(0.0, 0, 0) * (20 - len(levels))
    return HDR.pack(HDR.size + len(body), code, seg, sec, 0) + body


# --------------------------------------------------------------------------- instrument master
class ScripMaster:
    def __init__(self):
        self.eq: Dict[str, dict] = {}       # SYMBOL -> {id, tick, name}
        self.nifty_fut: Optional[dict] = None
        self.loaded_at = 0.0

    def _col(self, row: dict, *names):
        for n in names:
            if n in row and row[n] not in (None, ""):
                return row[n]
        return None

    def load_text(self, text: str):
        rdr = csv.DictReader(io.StringIO(text))
        today = date.today()
        best_fut = None
        for r in rdr:
            exch = self._col(r, "SEM_EXM_EXCH_ID", "EXCH_ID")
            seg = self._col(r, "SEM_SEGMENT", "SEGMENT")
            inst = (self._col(r, "SEM_INSTRUMENT_NAME", "INSTRUMENT") or "").upper()
            sym = (self._col(r, "SEM_TRADING_SYMBOL", "UNDERLYING_SYMBOL", "SYMBOL_NAME") or "").upper()
            sid = self._col(r, "SEM_SMST_SECURITY_ID", "SECURITY_ID")
            if exch != "NSE" or not sid:
                continue
            if seg == "E" and inst == "EQUITY" and (self._col(r, "SEM_SERIES", "SERIES") or "EQ") == "EQ":
                self.eq[sym] = {"id": str(sid), "tick": float(self._col(r, "SEM_TICK_SIZE", "TICK_SIZE") or 0) or None,
                                "name": self._col(r, "SM_SYMBOL_NAME", "SYMBOL_NAME", "SEM_CUSTOM_SYMBOL") or sym}
            elif seg == "D" and inst == "FUTIDX" and (sym.startswith("NIFTY-") or (self._col(r, "UNDERLYING_SYMBOL") or "").upper() == "NIFTY"):
                exp = self._col(r, "SEM_EXPIRY_DATE", "SM_EXPIRY_DATE")
                try:
                    ed = datetime.fromisoformat(str(exp).split(" ")[0]).date()
                except Exception:
                    continue
                if ed >= today and (best_fut is None or ed < best_fut["expiry"]):
                    best_fut = {"id": str(sid), "expiry": ed, "symbol": sym}
        self.nifty_fut = best_fut
        self.loaded_at = time.time()
        log.info("scrip master: %d NSE equities, NIFTY fut %s", len(self.eq), best_fut)

    async def load(self):
        async with httpx.AsyncClient(timeout=60) as c:
            r = await c.get(SCRIP_CSV)
            r.raise_for_status()
            self.load_text(r.text)

    def search(self, q: str, limit: int = 20) -> List[dict]:
        q = q.upper().strip()
        if not q:
            return []
        hits = [(s, v) for s, v in self.eq.items() if s.startswith(q)]
        hits += [(s, v) for s, v in self.eq.items() if q in s and not s.startswith(q)]
        hits += [(s, v) for s, v in self.eq.items() if q in str(v["name"]).upper() and (s, v) not in hits]
        return [{"sym": s, "name": v["name"], "id": v["id"]} for s, v in hits[:limit]]


# --------------------------------------------------------------------------- live depth feed
class DhanDepthFeed:
    name = "dhan-20depth"
    latency_note = "Dhan 20-level depth WebSocket (event-driven)"

    def __init__(self, client_id: str, token: str, eq_ids: Dict[str, str], fut_id: Optional[str]):
        self.client_id = client_id
        self.token = token
        self.eq_ids = eq_ids                     # sym(.NS) -> security id
        self.fut_id = fut_id
        self.by_id = {(1, int(v)): k for k, v in eq_ids.items()}
        if fut_id:
            self.by_id[(2, int(fut_id))] = "NIFTY-FUT"
        self.bids: Dict[str, list] = {}
        self.asks: Dict[str, list] = {}
        self.status = "init"
        self.last_msg = 0.0
        self.msgs = 0
        self.stop = False
        self.url = DEPTH_WSS

    def _sub_messages(self) -> List[str]:
        insts = [{"ExchangeSegment": "NSE_EQ", "SecurityId": str(v)} for v in self.eq_ids.values()]
        if self.fut_id:
            insts.append({"ExchangeSegment": "NSE_FNO", "SecurityId": str(self.fut_id)})
        msgs = []
        for i in range(0, len(insts), 50):
            batch = insts[i:i + 50]
            msgs.append(json.dumps({"RequestCode": 23, "InstrumentCount": len(batch), "InstrumentList": batch}))
        return msgs

    async def stream(self) -> AsyncIterator[tuple]:
        import websockets  # lazy import
        url = f"{self.url}?token={self.token}&clientId={self.client_id}&authType=2"
        backoff = 1.0
        while not self.stop:
            try:
                self.status = "connecting"
                async with websockets.connect(url, ping_interval=10, ping_timeout=10, max_size=2 ** 22,
                                              open_timeout=15) as ws:
                    for m in self._sub_messages():
                        await ws.send(m)
                    self.status = "connected"
                    backoff = 1.0
                    async for msg in ws:
                        if self.stop:
                            break
                        if isinstance(msg, str):
                            continue
                        ts = time.time()
                        self.last_msg = ts
                        self.msgs += 1
                        for code, seg, sec, levels in parse_packets(msg):
                            if code == 50:
                                self.status = "server-disconnect"
                                log.warning("dhan: server disconnect packet")
                                continue
                            sym = self.by_id.get((seg, sec))
                            if not sym:
                                continue
                            (self.bids if code == 41 else self.asks)[sym] = levels
                            b, a = self.bids.get(sym), self.asks.get(sym)
                            if not b or not a:
                                continue
                            if sym == "NIFTY-FUT":
                                bp, bq = b[0][0], b[0][1]
                                ap, aq = a[0][0], a[0][1]
                                yield ("index", sym, (bp * aq + ap * bq) / (bq + aq), ts)
                            else:
                                yield ("book", sym, (b, a), ts)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.status = f"error: {type(e).__name__}: {str(e)[:120]}"
                log.warning("dhan feed error: %s — reconnecting in %.0fs", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(30.0, backoff * 2)
