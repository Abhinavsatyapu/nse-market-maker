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

from .markets import NSE, Market

CANDIDATES = NSE.candidates
FALLBACK = NSE.fallback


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


async def screen(top_n: int = 8, market: Market = NSE, extra=None) -> List[Dict]:
    names = list(dict.fromkeys(market.candidates + list(extra or [])))
    sfx = market.yahoo_suffix
    sem = asyncio.Semaphore(15)

    async def one(client, sym):
        async with sem:
            return await yahoo_daily(client, sym)
    async with httpx.AsyncClient(headers=UA) as client:
        res = await asyncio.gather(*(one(client, s + sfx) for s in names))
    out = []
    unit = market.turnover_unit[0]
    for s, d in zip(names, res):
        if not d:
            continue
        ap, atr, to = atr_pct(d["rows"])
        if ap is None:
            continue
        close = d["rows"][-1][2]
        out.append({"sym": s + sfx, "name": s, "close": round(close, 2), "atr": round(atr, 2),
                    "atr_pct": round(ap, 2), "turnover_cr": round(to / unit, 1),
                    "eligible": to >= market.min_turnover and close >= market.min_price})
    out.sort(key=lambda x: (not x["eligible"], -x["atr_pct"]))
    for i, x in enumerate(out):
        x["selected"] = x["eligible"] and i < top_n
    log.info("%s screener: %d scored, %d selected", market.code, len(out), sum(x["selected"] for x in out))
    return out


def fallback_universe(market: Market = NSE) -> List[Dict]:
    sfx = market.yahoo_suffix
    return [{"sym": s + sfx, "name": s, "close": p, "atr": a, "atr_pct": round(a / p * 100, 2),
             "turnover_cr": None, "eligible": True, "selected": True} for s, (p, a) in market.fallback.items()]
