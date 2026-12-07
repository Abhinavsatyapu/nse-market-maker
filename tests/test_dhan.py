import asyncio
import json

from mm.dhan import DhanDepthFeed, ScripMaster, build_packet, parse_packets
from mm.engine import Config, Engine


def test_parse_roundtrip():
    bids = [(100.0 - i * 0.05, 100 + i, 3) for i in range(20)]
    asks = [(100.05 + i * 0.05, 90 + i, 2) for i in range(20)]
    msg = build_packet(41, 1, 1333, bids) + build_packet(51, 1, 1333, asks)
    out = parse_packets(msg)
    assert [o[0] for o in out] == [41, 51]
    assert out[0][2] == 1333 and len(out[0][3]) == 20
    assert abs(out[0][3][0][0] - 100.0) < 1e-9 and out[1][3][0][1] == 90


def test_scrip_master_compact():
    csv = ("SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_EXPIRY_CODE,SEM_TRADING_SYMBOL,"
           "SEM_LOT_UNITS,SEM_CUSTOM_SYMBOL,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,SEM_TICK_SIZE,SEM_EXPIRY_FLAG,"
           "SEM_EXCH_INSTRUMENT_TYPE,SEM_SERIES,SM_SYMBOL_NAME\n"
           "NSE,E,3499,EQUITY,,TATASTEEL,1,Tata Steel,,,,1.0,,ES,EQ,TATA STEEL LIMITED\n"
           "NSE,D,52175,FUTIDX,0,NIFTY-Dec2099-FUT,65,NIFTY DEC FUT,2099-12-29 14:30:00,-0.01,XX,10.0,M,FUTIDX,NA,\n"
           "NSE,D,52176,FUTIDX,1,NIFTY-Jan2100-FUT,65,NIFTY JAN FUT,2100-01-26 14:30:00,-0.01,XX,10.0,M,FUTIDX,NA,\n"
           "BSE,E,500470,EQUITY,,TATASTEEL,1,Tata Steel,,,,1.0,,ES,A,TATA STEEL LIMITED\n")
    m = ScripMaster()
    m.load_text(csv)
    assert m.eq["TATASTEEL"]["id"] == "3499"
    assert m.nifty_fut["id"] == "52175"
    assert m.search("tata")[0]["sym"] == "TATASTEEL"


def test_engine_on_book_quotes_inside_book_and_fills():
    e = Engine(Config())
    e.add("SAIL.NS", 0.0, 3.0)
    bids = [(130.00 - i * 0.01, 5000, 10) for i in range(20)]
    asks = [(130.02 + i * 0.01, 5000, 10) for i in range(20)]
    e.on_book("SAIL.NS", bids, asks, 11 * 3600)
    b = e.books["SAIL.NS"]
    assert b.bid is not None and b.ask is not None
    assert b.bid < asks[0][0] and b.ask > bids[0][0]
    my_bid = b.bid
    # market crashes through my bid → paper buy fill at my price
    crash_b = [(my_bid - 0.05 - i * 0.01, 5000, 10) for i in range(20)]
    crash_a = [(my_bid - 0.01 + i * 0.01, 5000, 10) for i in range(20)]
    e.on_book("SAIL.NS", crash_b, crash_a, 11 * 3600 + 1)
    assert b.inv == b.clip and e.fill_log[0]["px"] == round(my_bid, 4)


def test_dhan_feed_against_local_ws():
    import websockets

    async def run():
        got_sub = {}

        async def handler(ws):
            got_sub["msg"] = json.loads(await ws.recv())
            bids = [(500.0 - i * 0.05, 100, 1) for i in range(20)]
            asks = [(500.05 + i * 0.05, 100, 1) for i in range(20)]
            await ws.send(build_packet(41, 1, 3499, bids) + build_packet(51, 1, 3499, asks))
            fb = [(26000.0, 65, 1)] + [(26000.0 - i, 65, 1) for i in range(1, 20)]
            fa = [(26000.2, 65, 1)] + [(26000.2 + i, 65, 1) for i in range(1, 20)]
            await ws.send(build_packet(41, 2, 52175, fb) + build_packet(51, 2, 52175, fa))
            await asyncio.sleep(0.5)

        async with websockets.serve(handler, "127.0.0.1", 8765):
            f = DhanDepthFeed("100", "tok", {"TATASTEEL.NS": "3499"}, "52175")
            f.url = "ws://127.0.0.1:8765/twentydepth"
            out = []
            async for item in f.stream():
                out.append(item)
                if len(out) == 2:
                    f.stop = True
                    break
            return got_sub["msg"], out

    sub, out = asyncio.run(run())
    assert sub["RequestCode"] == 23 and sub["InstrumentCount"] == 2
    assert out[0][0] == "book" and out[0][1] == "TATASTEEL.NS" and out[0][2][0][0][0] == 500.0
    assert out[1][0] == "index" and 26000.0 < out[1][2] < 26000.2


def test_pump_survives_consumer_timeouts():
    from mm.app import pump_feed

    async def slow_feed():
        for i in range(3):
            await asyncio.sleep(0.3)      # slower than the consumer's timeout
            yield ("stock", "X.NS", 100.0 + i, 0.0)

    async def run():
        q = asyncio.Queue()
        t = asyncio.create_task(pump_feed(slow_feed(), q))
        got = []
        while True:
            try:
                item = await asyncio.wait_for(q.get(), timeout=0.1)
            except asyncio.TimeoutError:
                continue
            if item is StopAsyncIteration:
                break
            got.append(item)
        await t
        return got

    assert len(asyncio.run(run())) == 3


def test_tiingo_feed_parses_quotes_and_trades():
    import websockets
    from mm.feeds import TiingoIEXFeed

    async def run():
        async def handler(ws):
            sub = json.loads(await ws.recv())
            assert sub["eventData"]["tickers"][0] == "sofi"
            await ws.send(json.dumps({"messageType": "I", "response": {"code": 200, "message": "Success"}}))
            await ws.send(json.dumps({"messageType": "A", "service": "iex", "data":
                ["Q", "2026-12-07T14:31:00Z", 1796650260000000000, "sofi", 300, 28.40, 28.405, 28.41, 500,
                 None, None, 0, 0, None, None, None]}))
            await ws.send(json.dumps({"messageType": "A", "service": "iex", "data":
                ["T", "2026-12-07T14:31:01Z", 1796650261000000000, "spy", None, None, None, None, None,
                 680.5, 100, 0, 0, 0, 0, 0]}))
            await asyncio.sleep(0.5)

        async with websockets.serve(handler, "127.0.0.1", 8766):
            f = TiingoIEXFeed("k", ["SOFI"])
            f.URL = "ws://127.0.0.1:8766"
            out = []
            async for it in f.stream():
                out.append(it)
                if len(out) == 2:
                    f.stop = True
                    break
            return out

    out = asyncio.run(run())
    assert out[0][0] == "book" and out[0][1] == "SOFI" and out[0][2][0][0] == (28.40, 300, 1)
    assert out[1] == ("index", "SPY", 680.5, out[1][3])
