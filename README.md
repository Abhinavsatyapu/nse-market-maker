# Market-Making Desk: NSE + US (paper)

One service, two desks: **NSE** at `/` and **US equities** at `/us/` (same strategy,
market-specific sessions, ticks, charges, currency, universe and data feeds).

| | NSE | US |
|---|---|---|
| Session (local) | pre-open 09:00, quote 09:15–15:15, flatten 15:20, close 15:30 IST | pre-market watch 09:00, quote 09:30–15:45, flatten 15:50, close 16:00 ET |
| Tick | NSE price bands | $0.01 (≥ $1) |
| Radar index lead | NIFTY / NIFTY futures (Dhan) | S&P 500 futures (ES=F) / SPY (Finnhub) |
| Live feed | Dhan 20-level depth WebSocket | Finnhub real-time trades WebSocket |
| Fallback feed | Yahoo 3 s polling | Yahoo 3 s polling |
| Default sizing | ₹50k clip, ₹15 L gross, ₹25k daily stop | $10k clip, $250k gross, $3k daily stop |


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

## Controls (dashboard → Bot controls, PIN-protected)
* **Pick stocks**: search any NSE symbol, add up to 50, optionally also add the screener's top N each morning.
* **Start / Stop**: stop = no new risk, inventory worked out; **KILL** = cancel + flatten everything now.
* **Pause / resume** a single stock from the Quote monitor.
* **Strategy parameters**: desk defaults and per-stock overrides, applied live.
* **Dhan**: paste client ID + access token → 20-level live order book + NIFTY futures lead.

## Risk controls
Desk daily loss limit (auto-kill), per-stock loss limit (flatten + pause), desk gross limit,
per-stock inventory cap, gap filter, opening guard, 15:15 unwind / 15:20 flatten, requote
hysteresis (keeps order-to-trade ratio low). KPIs: net/gross, spread capture vs adverse,
charges, max drawdown, quote uptime, order-to-trade, markouts 5/30/60 s, VaR, latency p50/p99.

## Run locally
```bash
pip install -r requirements.txt
FEED=sim SIM_SPEED=60 uvicorn mm.app:app --port 8000   # synthetic market, fast-forward
FEED=yahoo uvicorn mm.app:app --port 8000               # live NSE prices (market hours)
pytest -q
```

## Free hosting: GitHub Actions (current)
`.github/workflows/run-desk.yml` runs both desks on GitHub's runners during market hours
(starts ~40 min before 09:00 IST and 09:00 ET, Mon–Fri). Each run publishes its live URL to
GitHub Pages (`docs/index.html` → stable link), hands encrypted state to the next run before the
6-hour job limit, and goes offline between sessions. Repo secrets: `CONTROL_PIN`, `STATE_KEY`
(random string), optional `FINNHUB_TOKEN`, `DHAN_CLIENT_ID`, `DHAN_ACCESS_TOKEN`.

## ML dataset
Every session the workflow exports daily, encrypted archives to the **`ml-data`** branch
(permanent, unlike Actions artifacts). Per trading day: `fills.csv.gz` (every paper trade),
`decisions.csv.gz` (5-second feature snapshots per stock: price, my quotes, inventory, toxicity,
order-flow imbalance, index velocity, skew, spread, state, running P&L), `events.csv.gz`, `summary.json`.
Decrypt: `git clone -b ml-data <repo> && cd nse-market-maker && STATE_KEY=<key> sh decrypt_data.sh`.

## Deploy free, always-on (Northflank Sandbox)
1. northflank.com → sign up with GitHub (free Sandbox plan) → **Create project** (region closest to India).
2. **Create service → Combined service** → repo `Abhinavsatyapu/nse-market-maker`, branch `main`,
   build type **Dockerfile** (`/Dockerfile`), port **8080** (HTTP, public).
3. Environment: `CONTROL_PIN`, optional `FINNHUB_TOKEN`, `DHAN_CLIENT_ID`, `DHAN_ACCESS_TOKEN`, `DATABASE_URL`,
   and `PUBLIC_URL` = the service's public URL (enables the self-ping keep-awake).

## Deploy (Render)
1. Push this repo to GitHub → Render → New → Blueprint → pick the repo (`render.yaml`).
2. Optional env: `DATABASE_URL` (Postgres — keeps history across redeploys),
   `DASH_USER` / `DASH_PASS` (password-protect the dashboard).
3. Keep-awake: the app pings its own URL every 4 min, and
   `.github/workflows/keepalive.yml` pings `/health` every 5 min — set the GitHub
   repo variable `MM_URL` to the Render URL.

## Latency — where the time goes
* Engine tick→quote decision: ~5–10 µs p50 (shown live on the dashboard).
* Feed: **Dhan 20-level depth WebSocket** (event-driven, NSE EQ + F&O, 50 instruments per
  connection, free with Dhan's Trading API). Yahoo polling (seconds) is only the fallback.
* Network: Render Singapore ≈ tens of ms to Mumbai. Serious latency needs a Mumbai
  VM (e.g. AWS ap-south-1) and, for true HFT, NSE co-location via a broker.

## Tuning (env vars `MM_<FIELD>`)
e.g. `MM_FEE_BPS_PER_SIDE=1.6`, `MM_MAX_CLIPS=6`, `MM_CLIP_NOTIONAL=50000`,
`MM_VOL_SPREAD_MULT=2.0`, `MM_WIDEN_AT=0.45`, `MM_PULL_AT=0.70`.
