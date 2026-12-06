from mm.engine import CLOSE, OPEN, PREOPEN, UNWIND, Config, Engine, nse_tick
from mm.feeds import SimFeed
from mm.universe import fallback_universe


def run_day(seed=7, **cfg):
    e = Engine(Config(**cfg))
    for x in fallback_universe():
        e.add(x["sym"], x["close"], x["atr"])
    feed = SimFeed({b.sym: (b.last, b.sigma_day) for b in e.books.values()}, seed=seed)
    seen = {"preopen_quotes": 0, "unwind_wrong_side": 0}
    for clk in range(PREOPEN - 60, CLOSE + 5):
        for kind, sym, px, _ in feed.step(1.0):
            if kind == "index":
                e.on_index(clk, px)
            else:
                e.on_tick(sym, px, clk, clk)
        e.heartbeat(clk, clk)
        for b in e.books.values():
            if PREOPEN <= clk < OPEN and (b.bid or b.ask):
                seen["preopen_quotes"] += 1
            if clk >= UNWIND and ((b.inv > 0 and b.bid) or (b.inv < 0 and b.ask)):
                seen["unwind_wrong_side"] += 1
    return e, seen


def test_ticks():
    assert nse_tick(172) == 0.01 and nse_tick(480) == 0.05 and nse_tick(2450) == 0.10 and nse_tick(6000) == 0.5


def test_full_day_flat_and_rules():
    e, seen = run_day()
    t = e.totals()
    assert t["fills"] > 50
    assert t["open_positions"] == 0, "must be flat overnight"
    assert seen["preopen_quotes"] == 0, "no quoting in pre-open"
    assert seen["unwind_wrong_side"] == 0, "unwind only reduces inventory"
    for b in e.books.values():
        assert b.max_abs_inv <= b.clip * (e.cfg.max_clips + 1)


def test_inventory_skew_direction():
    e = Engine(Config())
    e.add("X.NS", 500.0, 10.0)
    b = e.books["X.NS"]
    e.on_tick("X.NS", 500.0, 11 * 3600)
    flat_bid, flat_ask = b.bid, b.ask
    b.inv = 3 * b.clip
    e.on_tick("X.NS", 500.0, 11 * 3600 + 1)
    assert b.r < 500.0 and b.ask <= flat_ask and b.bid <= flat_bid, "long → shift quotes down"


def test_spread_covers_charges():
    e, _ = run_day(seed=3)
    for b in e.books.values():
        if b.delta:
            assert b.delta >= 2 * b.last * e.cfg.fee_bps_per_side / 1e4 - 1e-9
