# Kalshi × Polymarket — World Cup Arbitrage Dashboard

A live dashboard that sweeps **Kalshi** and **Polymarket** World Cup markets,
aligns every comparable market (moneyline, spreads, totals, team totals, BTTS,
2nd-half, correct score, corners) across both venues, and ranks cross-venue
**arbitrage opportunities** by lockable edge and mid-price divergence.

Read-only public market data only — no API keys, no orders, no trading code.

## Features

- **Upcoming game** view: auto-detects the live/next fixture and lists all its
  aligned markets ranked.
- **Top opportunities** across all near-term games, with K/P bid·ask·spread shown
  side by side.
- **Edge** = `1 − (best YES ask + best NO ask)` across venues — the guaranteed
  profit fraction of buying the YES leg on the cheaper venue and the NO leg on the
  cheaper venue (exactly one pays $1).
- **Portfolio /$100** and **EV**: splits a $100 bankroll across the two venues for
  the lock and shows the locked profit.
- Background sweeper refreshes both venues continuously (Kalshi nested-market
  events; Polymarket Gamma metadata cached + CLOB batch `/prices`); the page polls
  a cached snapshot once per second.

## Run locally

Requires Python 3.11+ (standard library only).

```bash
git clone https://github.com/kyungphillee26/kalshi-poly-arb.git
cd kalshi-poly-arb
python3.11 -m arbdash.arb            # http://127.0.0.1:8800
```

Options:

```bash
python3.11 -m arbdash.arb --hours 0      # include all open games (default: next 48h)
python3.11 -m arbdash.arb --port 9000
python3.11 -m arbdash.arb --once         # one sweep -> JSON to stdout, then exit
```

First load takes ~30s while the first sweep builds its metadata cache.

## Deploy a public URL (Render, free)

1. Push this repo to GitHub.
2. At https://render.com → **New → Web Service** → connect the repo.
3. Render reads `render.yaml` (Python · `pip install -e .` · `python -m arbdash.arb`)
   and binds `0.0.0.0:$PORT` automatically. Click **Create Web Service**.

## How edge is computed

For each binary outcome present on both venues:

```
yes_ask = min(kalshi_yes_ask, poly_yes_ask)   # buy YES on the cheaper venue
no_ask  = min(kalshi_no_ask,  poly_no_ask)    # buy NO  on the cheaper venue
edge    = 1 − (yes_ask + no_ask)              # > 0  ⇒ risk-free lock
```

**Caveats:** prices are top-of-book only (no depth/size), fees are not netted, and
both venues are assumed to resolve the outcome identically. Treat positive edges as
candidates to size-check, not guaranteed profit — pre-match edges are typically
within fee/slippage noise; the real ones appear during live play.

## Layout

```
arbdash/
  arb.py          # sweeper + HTTP server + dashboard page
  polymarket.py   # Polymarket Gamma + CLOB client (batch pricing)
tests/
  test_polymarket.py
```
