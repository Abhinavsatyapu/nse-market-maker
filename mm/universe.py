"""
Volatility screener: pick the most volatile liquid NSE stocks each morning.

Rank = ATR%(14) — average true range as % of price — among stocks that pass
liquidity (avg daily turnover) and price filters. Higher ATR% = more price
swings through our bid/ask = more spread-capture opportunities (and more risk,
which the inventory skew + radar + hard cap manage).
"""
from __future__ import annotations

import asyncio
import logging
from typing import Dict, List

import httpx

from .feeds import UA, yahoo_daily

log = logging.getLogger("universe")

# Liquid F&O names with a history of high intraday range. Screener ranks them live.
CANDIDATES = [
    "ADANIENT", "ADANIPORTS", "ADANIGREEN", "TATASTEEL", "VEDL", "HINDALCO", "JINDALSTEL",
    "SAIL", "NMDC", "BHEL", "BEL", "HAL", "RVNL", "IRFC", "PFC", "RECLTD", "PNB",
    "BANKBARODA", "CANBK", "SBIN", "TATAPOWER", "DLF", "LODHA", "INDUSINDBK", "BAJFINANCE",
    "MOTHERSON", "ETERNAL", "SUZLON", "IREDA", "NHPC", "ONGC", "COALINDIA", "IDEA",
    "DIXON", "POLYCAB", "TRENT", "BSE", "CDSL", "MCX", "ANGELONE",
]

# Fallback (used only if the screener cannot reach the data source)
FALLBACK = {"TATASTEEL": (172.0, 3.3), "ADANIENT": (2450.0, 70.0), "VEDL": (480.0, 11.0),
            "SAIL": (130.0, 3.0), "BHEL": (250.0, 6.5), "PNB": (110.0, 2.4),
            "IDEA": (9.5, 0.35), "RVNL": (380.0, 11.0)}


def atr_pct(rows, n: int = 14):
    if len(rows) < n + 1:
        return None, None, None
    trs = []
    for i in range(1, len(rows)):
        h, l, c, _ = rows[i]
        pc = rows[i - 1][2]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    atr = sum(trs[-n:]) / n
    close = rows[-1][2]
    turnover = sum(r[2] * r[3] for r in rows[-20:]) / min(20, len(rows))
    return atr / close * 100, atr, turnover


async def screen(top_n: int = 8, min_turnover_cr: float = 200.0, min_price: float = 20.0, extra=None) -> List[Dict]:
    names = list(dict.fromkeys(CANDIDATES + list(extra or [])))
    async with httpx.AsyncClient(headers=UA) as client:
        res = await asyncio.gather(*(yahoo_daily(client, s + ".NS") for s in names))
    out = []
    for s, d in zip(names, res):
        if not d:
            continue
        ap, atr, to = atr_pct(d["rows"])
        if ap is None:
            continue
        close = d["rows"][-1][2]
        to_cr = to / 1e7
        out.append({"sym": s + ".NS", "name": s, "close": round(close, 2), "atr": round(atr, 2),
                    "atr_pct": round(ap, 2), "turnover_cr": round(to_cr, 1),
                    "eligible": to_cr >= min_turnover_cr and close >= min_price})
    out.sort(key=lambda x: (not x["eligible"], -x["atr_pct"]))
    for i, x in enumerate(out):
        x["selected"] = x["eligible"] and i < top_n
    log.info("screener: %d scored, %d selected", len(out), sum(x["selected"] for x in out))
    return out


def fallback_universe() -> List[Dict]:
    return [{"sym": s + ".NS", "name": s, "close": p, "atr": a, "atr_pct": round(a / p * 100, 2),
             "turnover_cr": None, "eligible": True, "selected": True} for s, (p, a) in FALLBACK.items()]
