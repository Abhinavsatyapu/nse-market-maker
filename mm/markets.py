"""Market definitions: sessions, tick rules, currency, data symbols, universe."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Dict, List, Tuple
from zoneinfo import ZoneInfo


def hm(h: int, m: int) -> int:
    return h * 3600 + m * 60


def nse_tick(price: float) -> float:
    """NSE cash / stock-futures tick size by price band."""
    if price < 250:
        return 0.01
    if price <= 1000:
        return 0.05
    if price <= 5000:
        return 0.10
    if price <= 10000:
        return 0.50
    if price <= 20000:
        return 1.00
    return 5.00


def us_tick(price: float) -> float:
    """Reg NMS Rule 612: $0.01 at/above $1 ($0.005 for some tight-spread names), $0.0001 below $1."""
    return 0.01 if price >= 1.0 else 0.0001


@dataclass
class Market:
    code: str
    name: str
    tz: ZoneInfo
    currency: str
    locale: str
    PREOPEN: int
    OPEN: int
    GUARD_END: int
    GAP_RELEASE: int
    UNWIND: int
    FLATTEN: int
    CLOSE: int
    tick: Callable[[float], float]
    yahoo_suffix: str
    index_symbol: str            # futures-speed proxy for the radar
    index_label: str
    candidates: List[str]
    fallback: Dict[str, Tuple[float, float]]
    min_turnover: float          # screener liquidity floor, in currency units per day
    turnover_unit: Tuple[float, str]
    min_price: float
    cfg_defaults: Dict[str, float] = field(default_factory=dict)
    preopen_label: str = "PRE-OPEN"

    @property
    def SESSION(self) -> int:
        return self.CLOSE - self.OPEN


NSE = Market(
    code="NSE", name="NSE India", tz=ZoneInfo("Asia/Kolkata"), currency="₹", locale="en-IN",
    PREOPEN=hm(9, 0), OPEN=hm(9, 15), GUARD_END=hm(9, 20), GAP_RELEASE=hm(9, 30),
    UNWIND=hm(15, 15), FLATTEN=hm(15, 20), CLOSE=hm(15, 30),
    tick=nse_tick, yahoo_suffix=".NS", index_symbol="^NSEI", index_label="NIFTY",
    candidates=["ADANIENT", "ADANIPORTS", "ADANIGREEN", "TATASTEEL", "VEDL", "HINDALCO", "JINDALSTEL",
                "SAIL", "NMDC", "BHEL", "BEL", "HAL", "RVNL", "IRFC", "PFC", "RECLTD", "PNB",
                "BANKBARODA", "CANBK", "SBIN", "TATAPOWER", "DLF", "LODHA", "INDUSINDBK", "BAJFINANCE",
                "MOTHERSON", "ETERNAL", "SUZLON", "IREDA", "NHPC", "ONGC", "COALINDIA", "IDEA",
                "DIXON", "POLYCAB", "TRENT", "BSE", "CDSL", "MCX", "ANGELONE"],
    fallback={"TATASTEEL": (172.0, 3.3), "ADANIENT": (2450.0, 70.0), "VEDL": (480.0, 11.0),
              "SAIL": (130.0, 3.0), "BHEL": (250.0, 6.5), "PNB": (110.0, 2.4),
              "IDEA": (9.5, 0.35), "RVNL": (380.0, 11.0)},
    min_turnover=200e7, turnover_unit=(1e7, "₹ cr/day"), min_price=20.0,
)

US = Market(
    code="US", name="US equities", tz=ZoneInfo("America/New_York"), currency="$", locale="en-US",
    PREOPEN=hm(9, 0), OPEN=hm(9, 30), GUARD_END=hm(9, 35), GAP_RELEASE=hm(9, 45),
    UNWIND=hm(15, 45), FLATTEN=hm(15, 50), CLOSE=hm(16, 0),
    tick=us_tick, yahoo_suffix="", index_symbol="ES=F", index_label="S&P futures",
    candidates=[
        # mega/large-cap liquidity leaders
        "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "GOOG", "META", "TSLA", "AVGO", "BRK-B", "JPM", "V", "MA",
        "LLY", "UNH", "XOM", "CVX", "COST", "WMT", "HD", "PG", "JNJ", "ABBV", "MRK", "PFE", "KO", "PEP",
        "BAC", "WFC", "C", "GS", "MS", "SCHW", "AXP", "BX", "ORCL", "CRM", "ADBE", "NFLX", "AMD", "INTC",
        "QCOM", "TXN", "MU", "AMAT", "LRCX", "KLAC", "ARM", "TSM", "ASML", "IBM", "CSCO", "NOW", "UBER",
        "SHOP", "ABNB", "PYPL", "DIS", "NKE", "SBUX", "MCD", "BA", "CAT", "DE", "GE", "LMT", "RTX", "F",
        "GM", "T", "VZ", "CMCSA", "BABA", "PDD", "JD",
        # high-volume / high-volatility names
        "PLTR", "COIN", "MSTR", "SMCI", "MARA", "RIOT", "SOFI", "HOOD", "RIVN", "LCID", "AFRM", "UPST",
        "RBLX", "DKNG", "CVNA", "SNOW", "CRWD", "NET", "PANW", "DDOG", "ZS", "IONQ", "RGTI", "SOUN", "APP",
        "NIO", "SNAP", "PINS", "ROKU", "DELL", "HPE", "MRVL", "ON", "ENPH", "FSLR", "OXY", "SLB", "AAL",
        "UAL", "DAL", "CCL", "NCLH", "WBD", "PARA", "CHWY", "GME", "AMC", "TLRY", "BBAI", "OKLO", "SMR",
        "VST", "CEG", "CELH", "LULU", "TGT", "LOW",
        # liquid $5–$60 names (fit 1,000-share quotes)
        "BAC", "KMI", "HBAN", "KEY", "RF", "CSX", "KHC", "KVUE", "WBA", "VALE", "ITUB", "BBD", "NU", "GRAB",
        "PCG", "AES", "CLF", "X", "AGNC", "RIG", "HAL", "DVN", "CNQ", "BTG", "KGC", "GOLD", "SIRI", "LUMN",
        "JBLU", "PTON", "DNA", "OPEN", "CHPT", "PLUG", "QS", "ACHR", "JOBY", "LYFT", "PATH", "U", "S",
        "CCJ", "ET", "EPD", "HPQ", "WDC", "STX", "GLW", "UAA", "M", "KSS", "GAP", "AAL", "TEVA", "PFE"],
    fallback={"SOFI": (28.0, 1.3), "F": (12.0, 0.3), "INTC": (22.0, 0.9), "NIO": (6.0, 0.35), "SNAP": (9.0, 0.4),
              "AAL": (14.0, 0.5), "MARA": (15.0, 1.0), "RIVN": (14.0, 0.6)},
    min_turnover=300e6, turnover_unit=(1e6, "$ M/day"), min_price=5.0,
    # Desk preset: 1,000 shares per quote, $0.10 spread target, liquid stocks priced $5–$60
    cfg_defaults={"clip_shares": 1000, "target_spread": 0.10, "universe_max_price": 60.0,
                  "clip_notional": 10_000.0, "max_quote_notional": 60_000.0, "max_clips": 3, "vol_spread_mult": 0.5, "edge_margin": 1.25,
                  "skew_spreads_at_max": 2.0, "refill_spreads": 1.0, "widen_at": 0.45, "pull_at": 0.70,
                  "widen_mult": 2.0, "requote_ticks": 2, "max_symbol_loss": 1_500.0, "max_daily_loss": 7_500.0,
                  "max_gross_notional": 1_500_000.0, "fee_bps_per_side": 0.15, "max_gap_pct": 4.0},
    preopen_label="PRE-MARKET",
)

MARKETS = {"NSE": NSE, "US": US}

US.candidates = list(dict.fromkeys(US.candidates))
