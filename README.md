# NSE Market-Making Desk (paper)

Market-making bot + institutional dashboard for Indian stocks, built from the
"how market makers earn 5 paise a million times a day" reel:

| Pillar from the video | Implementation |
|---|---|
| Quoting (both sides, like a forex counter) | Two-sided quotes on every selected stock, NSE tick-snapped |
| Spread capture | Edge vs mid booked per fill; gross/net/charges split |
| Inventory skew (Avellaneda–Stoikov) | `r = s − qγσ²(T−t)`, `δ = γσ²(T−t) + (2/γ)ln(1+γ/k)` → long ⇒ both quotes shift down |
| Toxic-flow radar | Trade-flow imbalance + NIFTY velocity z (futures-speed proxy) → widen ×2 / cancel the threatened side |
| Zero overnight risk | 15:15 unwind-only, 15:20 hard flatten, flat at 15:30 |

Indian-market conditions added: NSE tick bands, charges-aware minimum spread
(never quote below round-trip break-even × 1.25), volatility-scaled spread
(≥ 2 × 1-minute σ), refill distance after fills (ladder, don't chase), pre-open
(09:00–09:15) price discovery with a gap filter (>3% gap ⇒ no quotes until 09:30),
opening guard (wider 09:15–09:20), desk gross limit ₹15 L, 1-minute VaR.

**Universe:** every morning the screener ranks ~40 liquid F&O names by ATR%(14)
(turnover ≥ ₹200 cr/day, price ≥ ₹20) and trades the top 8 most volatile.

**Execution:** PAPER. Fills happen only when the live price trades *through*
our quote (conservative). Every fill, quote decision (every 5 s) and day summary is
stored — that's the ML training set (`mm_fills`, `mm_decisions`, `mm_days`).

## Run locally
```bash
pip install -r requirements.txt
FEED=sim SIM_SPEED=60 uvicorn mm.app:app --port 8000   # synthetic market, fast-forward
FEED=yahoo uvicorn mm.app:app --port 8000               # live NSE prices (market hours)
pytest -q
```

## Deploy (Render, never sleeps)
1. Push this repo to GitHub → Render → New → Blueprint → pick the repo (`render.yaml`).
2. Optional env: `DATABASE_URL` (Postgres — keeps history across redeploys),
   `DASH_USER` / `DASH_PASS` (password-protect the dashboard).
3. Keep-awake: the app pings its own URL every 4 min, and
   `.github/workflows/keepalive.yml` pings `/health` every 5 min — set the GitHub
   repo variable `MM_URL` to the Render URL.

## Latency — where the time goes
* Engine tick→quote decision: ~5–10 µs p50 (shown live on the dashboard).
* Feed: Yahoo polling = seconds. For real low latency plug a broker websocket
  (Dhan / Zerodha Kite / Upstox) into `mm/feeds.py` (same `stream()` interface).
* Network: Render Singapore ≈ tens of ms to Mumbai. Serious latency needs a Mumbai
  VM (e.g. AWS ap-south-1) and, for true HFT, NSE co-location via a broker.

## Tuning (env vars `MM_<FIELD>`)
e.g. `MM_FEE_BPS_PER_SIDE=1.6`, `MM_MAX_CLIPS=6`, `MM_CLIP_NOTIONAL=50000`,
`MM_VOL_SPREAD_MULT=2.0`, `MM_WIDEN_AT=0.45`, `MM_PULL_AT=0.70`.
