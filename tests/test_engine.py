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


def test_daily_loss_limit_kills_and_flattens():
    e = Engine(Config(max_daily_loss=100.0))
    e.add("X.NS", 500.0, 10.0)
    b = e.books["X.NS"]
    b.inv, b.cash, b.last = 100, -50_000.0, 500.0   # long 100 @ 500
    b.last = 498.0                                   # −₹200 MTM
    e.heartbeat(11 * 3600, 0.0)
    assert e.killed and not e.enabled and b.inv == 0
    e.heartbeat(11 * 3600 + 1, 1.0)
    assert b.bid is None and b.ask is None


def test_stock_override_changes_clip_and_cap():
    e = Engine(Config())
    e.add("Y.NS", 100.0, 2.0)
    assert e.books["Y.NS"].clip == 500
    e.set_overrides("Y.NS", {"clip_notional": "20000", "max_clips": "2"})
    b = e.books["Y.NS"]
    assert b.clip == 200 and e.cfg_for(b).max_clips == 2 and e.cfg.max_clips == 6
    b.inv = 2 * b.clip
    e.on_tick("Y.NS", 100.0, 11 * 3600)
    assert b.bid is None and b.ask is not None, "at override cap → only sell side"


def test_us_market_full_day_flat_and_sessions():
    from mm.markets import US
    e = Engine(Config(clip_notional=10_000, fee_bps_per_side=0.15), market=US)
    for s, (p, a) in US.fallback.items():
        e.add(s, p, a)
    feed = SimFeed({b.sym: (b.last, b.sigma_day) for b in e.books.values()}, seed=5, idx_start=6800.0)
    feed.tick_fn = US.tick
    pre_quotes = 0
    for clk in range(US.PREOPEN - 60, US.CLOSE + 5):
        for kind, sym, px, _ in feed.step(1.0):
            (e.on_index(clk, px) if kind == "index" else e.on_tick(sym, px, clk, clk))
        e.heartbeat(clk, clk)
        if clk < US.OPEN:
            pre_quotes += sum(1 for b in e.books.values() if b.bid or b.ask)
    t = e.totals()
    assert pre_quotes == 0 and t["fills"] > 20 and t["open_positions"] == 0
    assert all(b.tick == 0.01 for b in e.books.values())


def test_yahoo_spark_parsing_both_shapes():
    import asyncio
    import httpx
    from mm.feeds import yahoo_spark

    v8 = {"AAPL": {"symbol": "AAPL", "timestamp": [1, 2], "close": [200.0, 201.5]},
          "TSLA": {"symbol": "TSLA", "timestamp": [1, 2], "close": [400.0, None]}}
    v7 = {"spark": {"result": [{"symbol": "NVDA", "response": [{"meta": {"regularMarketPrice": 180.25,
                                                                        "regularMarketTime": 5}}]}]}}

    async def run(payload):
        tr = httpx.MockTransport(lambda req: httpx.Response(200, json=payload))
        async with httpx.AsyncClient(transport=tr) as c:
            return await yahoo_spark(c, ["X"])
    a, b = asyncio.run(run(v8)), asyncio.run(run(v7))
    assert a["AAPL"] == (201.5, 2.0) and a["TSLA"][0] == 400.0 and b["NVDA"][0] == 180.25


def test_handoff_state_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/t.db")
    from mm.app import Desk
    from mm.markets import US
    from mm.store import Store
    st = Store()
    d = Desk(US, st)
    d.universe = [{"sym": "TSLA", "name": "TSLA", "selected": True}]
    d.engine.add("TSLA", 400.0, 16.0)
    b = d.engine.books["TSLA"]
    b.inv, b.cash, b.fills, b.edge = 25, -10_000.0, 7, 12.5
    snap = d.dump_state()
    import json
    snap = json.loads(json.dumps(snap))
    d2 = Desk(US, st)
    assert d2.load_state(snap)
    b2 = d2.engine.books["TSLA"]
    assert (b2.inv, b2.cash, b2.fills, b2.edge) == (25, -10_000.0, 7, 12.5)
    snap["day"] = "US-1999-01-01"
    assert not Desk(US, st).load_state(snap)


def test_fifo_trade_log_pnl():
    e = Engine(Config(fee_bps_per_side=0.0))
    e.add("Z.NS", 100.0, 2.0)
    b = e.books["Z.NS"]
    e._fill(b, +1, 100, 100.00, "QUOTE", 36000, 0)      # buy 100 @100
    e._fill(b, +1, 100, 99.00, "QUOTE", 36010, 0)       # buy 100 @99
    e._fill(b, -1, 150, 101.00, "QUOTE", 36070, 0)      # sell 150 @101 → closes 100@100 (+100) and 50@99 (+100)
    assert [t["net"] for t in e.trades] == [100.0, 100.0] and b.inv == 50
    assert abs(b.realized - 200.0) < 1e-9 and abs(b.avg_px() - 99.0) < 1e-9
    b.last = 98.0
    assert abs(b.unrealized() - (-50.0)) < 1e-9
    assert abs(b.mtm() - (b.realized + b.unrealized())) < 1e-6
    t = e.trades[0]
    assert t["side"] == "LONG" and t["hold_s"] in (60, 70)


def test_fixed_shares_and_target_spread():
    from mm.markets import US
    e = Engine(Config(clip_shares=1000, target_spread=0.10, vol_spread_mult=0.0, fee_bps_per_side=0.0), market=US)
    e.add("F", 12.0, 0.3)
    b = e.books["F"]
    e.on_tick("F", 12.0, 11 * 3600)
    assert b.clip == 1000 and b.ask - b.bid >= 0.10 - 1e-9


def test_reset_all_clears_pnl_and_kill_latch():
    e, _ = run_day(max_daily_loss=1.0)          # tiny limit: the desk gets killed during the day
    assert e.killed and e.totals()["fills"] > 0
    e.reset_all()
    t = e.totals()
    assert not e.killed and t["fills"] == 0 and t["trades"] == 0 and t["realized"] == 0
    assert all(b.inv == 0 and b.cash == 0 and not b.loss_hit for b in e.books.values())
    assert not e.trades and not e.fill_log


def test_quote_notional_cap():
    from mm.engine import clip_for
    c = Config(clip_shares=1000, max_quote_notional=60_000)
    assert clip_for(c, 20) == 1000 and clip_for(c, 700) == 85
    assert clip_for(Config(clip_shares=1000), 700) == 1000      # no cap set: unchanged
