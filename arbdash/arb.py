"""Live Kalshi vs Polymarket arbitrage sweep + dashboard for World Cup games.

A background thread continuously sweeps both venues (Kalshi nested-market events +
Polymarket Gamma metadata cached, CLOB batch /prices every cycle), aligns every
comparable market family per game on a canonical outcome key, and ranks
cross-venue opportunities by lockable arb edge / mid-price divergence. An HTTP
server serves a dashboard that polls the cached snapshot once per second.

Run:
    python3.11 -m arbdash.arb            # http://127.0.0.1:8800
    python3.11 -m arbdash.arb --once     # one sweep, print JSON, exit

Read-only market data on both venues (no auth, no orders).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import threading
import unicodedata
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .polymarket import PolymarketClient

KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
HDR = {"Accept": "application/json", "User-Agent": "kalshi-arb/0.1"}

# Kalshi per-game series -> family tag (one event per game inside each series).
KALSHI_FAMILIES = {
    "KXWCGAME": "ML", "KXWCSPREAD": "SPREAD", "KXWCTOTAL": "TOTAL",
    "KXWCTOTALGOAL": "TOTAL", "KXWCTEAMTOTAL": "TTOTAL", "KXWCBTTS": "BTTS",
    "KXWC2H": "2H_ML", "KXWC2HTOTAL": "2H_TOTAL", "KXWC2HSPREAD": "2H_SPREAD",
    "KXWC2HBTTS": "2H_BTTS", "KXWCSCORE": "SCORE", "KXWCCORNERS": "CORNERS",
    "KXWCTCORNERS": "TCORNERS",
}
# Polymarket event slug suffix -> handling hint.
POLY_SUFFIX = {
    "": "ML", "-second-half-result": "2H_ML", "-exact-score": "SCORE",
    "-total-corners": "CORNERS", "-more-markets": "MIXED",
}
WC_TAG_ID = 102232
MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}
STOP_WORDS = {"vs", "and", "of", "the", "dr", "ir", "fc"}
META_TTL = 120.0  # seconds to cache Polymarket Gamma metadata
KALSHI_FEE = 0.07  # rough taker fee fraction of price*(1-price), for net-edge estimate
WIDE_SPREAD = 0.10  # above this, a venue's mid is fictitious -> suppress divergence


# --------------------------------------------------------------------------- #
# small helpers
# --------------------------------------------------------------------------- #
def kget(path: str, retries: int = 2):
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(KALSHI_BASE + path, headers=HDR)
            with urllib.request.urlopen(req, timeout=15) as r:
                return json.loads(r.read().decode())
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(0.2 * (attempt + 1))
    raise last  # type: ignore[misc]


def fnum(x):
    try:
        return float(x) if x not in (None, "") else None
    except (TypeError, ValueError):
        return None


def num(text: str):
    m = re.search(r"(\d+(?:\.\d+)?)", text or "")
    return float(m.group(1)) if m else None


def _norm(s: str) -> str:
    """Lowercase + strip accents so 'Curaçao' == 'curacao' across venues."""
    return "".join(c for c in unicodedata.normalize("NFKD", (s or "").lower())
                   if not unicodedata.combining(c))


def words(name: str) -> list[str]:
    return [w for w in re.split(r"[^a-z]+", _norm(name)) if len(w) > 2 and w not in STOP_WORDS]


def side(text: str, aw: list[str], bw: list[str]) -> str | None:
    t = _norm(text)
    a = any(w in t for w in aw)
    b = any(w in t for w in bw)
    if a and not b:
        return "A"
    if b and not a:
        return "B"
    if "draw" in t or "tie" in t:
        return "DRAW"
    if a and b:  # both matched: pick the longer/earlier word hit
        return "A"
    return None


@dataclass
class Q:
    yb: float | None = None  # yes bid
    ya: float | None = None  # yes ask
    nb: float | None = None  # no bid
    na: float | None = None  # no ask

    @property
    def spread(self):
        return None if self.yb is None or self.ya is None else round(self.ya - self.yb, 4)

    @property
    def mid(self):
        return None if self.yb is None or self.ya is None else round((self.yb + self.ya) / 2, 4)


@dataclass
class Game:
    stem: str            # kalshi stem, e.g. 26JUN18CZERSA
    title: str
    date_iso: str
    kickoff: str
    aw: list[str] = field(default_factory=list)
    bw: list[str] = field(default_factory=list)
    poly_events: dict[str, str] = field(default_factory=dict)  # event_id -> hint
    est: bool = False  # kickoff time is estimated (no real occurrence_datetime)


# --------------------------------------------------------------------------- #
# canonical outcome keys
# --------------------------------------------------------------------------- #
def score_key(sub: str, aw, bw):
    d = re.findall(r"\d+", sub)
    if len(d) < 2:
        return ("SCORE", (sub or "").lower())
    hi, lo = d[0], d[1]
    s = side(sub, aw, bw)
    if s == "B":
        return ("SCORE", lo, hi)
    return ("SCORE", hi, lo)


def key_kalshi(family, sub, aw, bw):
    if family in ("ML", "2H_ML"):
        return (family, side(sub, aw, bw) or sub.lower())
    if family in ("SPREAD", "2H_SPREAD"):
        return (family, side(sub, aw, bw), num(sub))
    if family in ("TOTAL", "2H_TOTAL"):
        return (family, num(sub))
    if family == "TTOTAL":
        return (family, side(sub, aw, bw), num(sub))
    if family in ("BTTS", "2H_BTTS"):
        return (family,)
    if family == "SCORE":
        return score_key(sub, aw, bw)
    if family == "CORNERS":
        return (family, num(sub))
    if family == "TCORNERS":
        return (family, side(sub, aw, bw), num(sub))
    return (family, sub.lower())


def key_poly(group, question, hint, aw, bw):
    g = (group or "").lower()
    q = (question or "").lower()
    if hint == "ML":
        return ("ML", side(group, aw, bw) or g)
    if hint == "2H_ML":
        return ("2H_ML", side(group, aw, bw) or g)
    if hint == "SCORE":
        if "any other" in g:
            return ("SCORE", "other")
        d = re.findall(r"\d+", g)
        return ("SCORE", d[0], d[1]) if len(d) >= 2 else None
    if hint == "CORNERS":
        if "first corner" in g or "odd or even" in g or "1st half" in g or "first half" in g:
            return None
        tm = side(group, aw, bw)
        return ("TCORNERS", tm, num(g)) if tm else ("CORNERS", num(g))
    # MIXED (more-markets): spreads / totals / team totals / BTTS / 2H variants
    if "1st half" in g or "first half" in g:
        return None
    if "(-" in g or "(+" in g:
        fam = "2H_SPREAD" if ("2nd half" in q or "second half" in q) else "SPREAD"
        return (fam, side(group, aw, bw), num(g))
    if "both teams to score" in g:
        return ("2H_BTTS",) if ("2nd half" in g or "second half" in g) else ("BTTS",)
    if "o/u" in g or "over" in g:
        tm = side(group, aw, bw)
        half2 = "2nd half" in g
        if tm:
            return ("2H_TTOTAL", tm, num(g)) if half2 else ("TTOTAL", tm, num(g))
        return ("2H_TOTAL", num(g)) if half2 else ("TOTAL", num(g))
    return None


# --------------------------------------------------------------------------- #
# discovery
# --------------------------------------------------------------------------- #
def discover_games(horizon_hours: float | None = None) -> list[Game]:
    """Open KXWCGAME fixtures. If horizon_hours set, keep only games that are live
    or kick off within that many hours (where cross-venue gaps actually matter)."""
    d = kget("/events?series_ticker=KXWCGAME&status=open&with_nested_markets=true")
    now = dt.datetime.now(dt.timezone.utc)
    cutoff = now + dt.timedelta(hours=horizon_hours) if horizon_hours else None
    games = []
    for ev in d.get("events", []):
        et = ev["event_ticker"]
        stem = et.split("-", 1)[1] if "-" in et else et
        m = re.match(r"(\d{2})([A-Z]{3})(\d{2})", stem)
        if not m:
            continue
        yy, mon, dd = m.groups()
        date_iso = f"20{yy}-{MONTHS.get(mon, 1):02d}-{int(dd):02d}"
        title = ev.get("title", "")
        parts = re.split(r"\s+vs\.?\s+", title, flags=re.I)
        a = parts[0].strip() if parts else ""
        b = parts[1].strip() if len(parts) > 1 else ""
        # Real kickoff = a market's occurrence_datetime. Many games only carry
        # expected_expiration_time (settles ~2h after kickoff), so estimate from
        # that; bare date is a last resort. Picking the wrong field here mis-orders
        # which game is "next" (e.g. a date-only game appearing before a timed one).
        markets = ev.get("markets") or []
        occ = next((m.get("occurrence_datetime") for m in markets if m.get("occurrence_datetime")), "")
        exp = next((m.get("expected_expiration_time") for m in markets if m.get("expected_expiration_time")), "")
        est = False
        if occ:
            kickoff = occ
        elif exp:
            try:
                kickoff = (dt.datetime.fromisoformat(exp.replace("Z", "+00:00"))
                           - dt.timedelta(hours=2)).isoformat()
                est = True
            except ValueError:
                kickoff, est = date_iso, True
        else:
            kickoff, est = date_iso, True
        try:
            s = kickoff if "T" in kickoff else kickoff + "T12:00:00+00:00"
            ko = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            ko = None
        if cutoff and ko and ko > cutoff:
            continue  # too far out; skip
        games.append(Game(stem, title, date_iso, kickoff, words(a), words(b), est=est))
    return games


def build_poly_meta(c: PolymarketClient, games: list[Game]):
    """Bulk-fetch Gamma WC events, group by fixture, attach to matching games.

    Returns (token_map, game_keys) where token_map maps a kalshi stem to
    {canonical_key: (yes_token, no_token)} for every comparable poly market.
    """
    events = []
    for page in range(8):
        batch = c.list_events(limit=100, offset=page * 100, tag_id=WC_TAG_ID)
        events += [e for e in batch if e.slug.startswith("fifwc-")]
        if len(batch) < 100:
            break
    # group poly events by fixture stem (slug up to and incl. the date)
    fixtures: dict[str, dict] = {}
    for ev in events:
        m = re.match(r"(fifwc-.+?-\d{4}-\d{2}-\d{2})(.*)$", ev.slug)
        if not m:
            continue
        fstem, suffix = m.group(1), m.group(2)
        hint = POLY_SUFFIX.get(suffix)
        if hint is None:
            continue
        date = re.search(r"\d{4}-\d{2}-\d{2}", fstem).group(0)
        fixtures.setdefault(fstem, {"date": date, "events": [], "title": ""})
        fixtures[fstem]["events"].append((ev, hint))
        if suffix == "":
            fixtures[fstem]["title"] = ev.title

    token_map: dict[str, dict] = {}
    for g in games:
        # match a poly fixture by date + team-word overlap with the bare title
        best, best_score = None, 0
        for fstem, fx in fixtures.items():
            if fx["date"] != g.date_iso:
                continue
            tw = (fx["title"] or fstem).lower()
            sc = sum(1 for w in (g.aw + g.bw) if w in tw)
            if sc > best_score:
                best, best_score = fstem, sc
        if not best or best_score < 1:
            continue
        # Polymarket may name teams differently (USA vs "United States"). Learn the
        # poly names and merge into the game's team-words, aligned to A/B by overlap,
        # so team-level markets classify correctly instead of masquerading as match-level.
        pp = re.split(r"\s+vs\.?\s+", fixtures[best].get("title", ""), flags=re.I)
        if len(pp) == 2:
            pa, pb = words(pp[0]), words(pp[1])
            ov = lambda pw, ws: any(w in ws or any(w in x or x in w for x in ws) for w in pw)  # noqa: E731
            if ov(pa, g.bw) or ov(pb, g.aw):  # poly lists teams in reversed order
                pa, pb = pb, pa
            g.aw = list(dict.fromkeys(g.aw + pa))
            g.bw = list(dict.fromkeys(g.bw + pb))
        keymap: dict = {}
        for ev, hint in fixtures[best]["events"]:
            g.poly_events[ev.id] = hint
            for mk in ev.markets:
                if not mk.is_tradeable:
                    continue
                r = mk.raw
                group = r.get("groupItemTitle") or mk.question
                try:
                    toks = json.loads(r.get("clobTokenIds") or "[]")
                except json.JSONDecodeError:
                    continue
                if len(toks) < 2:
                    continue
                k = key_poly(group, mk.question, hint, g.aw, g.bw)
                if k is None:
                    continue
                keymap[k] = (str(toks[0]), str(toks[1]), group)
        if keymap:
            token_map[g.stem] = keymap
    return token_map


# --------------------------------------------------------------------------- #
# sweep
# --------------------------------------------------------------------------- #
def fetch_kalshi(games: list[Game]) -> dict[str, dict]:
    stems = {g.stem for g in games}
    out: dict[str, dict] = {s: {} for s in stems}

    def one(series_family):
        series, family = series_family
        try:
            d = kget(f"/events?series_ticker={series}&status=open&with_nested_markets=true")
        except Exception:  # noqa: BLE001
            return []
        rows = []
        gmap = {g.stem: g for g in games}
        for ev in d.get("events", []):
            stem = ev["event_ticker"].split("-", 1)[1] if "-" in ev["event_ticker"] else ""
            g = gmap.get(stem)
            if g is None:
                continue
            for mk in ev.get("markets", []):
                if mk.get("status") not in ("active", "open"):
                    continue
                sub = mk.get("yes_sub_title") or mk.get("title") or ""
                k = key_kalshi(family, sub, g.aw, g.bw)
                rows.append((stem, k, sub, Q(
                    fnum(mk.get("yes_bid_dollars")), fnum(mk.get("yes_ask_dollars")),
                    fnum(mk.get("no_bid_dollars")), fnum(mk.get("no_ask_dollars")))))
        return rows

    with ThreadPoolExecutor(max_workers=len(KALSHI_FAMILIES)) as ex:
        for rows in ex.map(one, KALSHI_FAMILIES.items()):
            for stem, k, sub, q in rows:
                out[stem][k] = (sub, q)
    return out


def fetch_poly(c: PolymarketClient, token_map: dict[str, dict]) -> dict[str, dict]:
    tokens = set()
    for keymap in token_map.values():
        for yt, nt, _ in keymap.values():
            tokens.add(yt)
            tokens.add(nt)
    prices = c.batch_prices(tokens) if tokens else {}
    out: dict[str, dict] = {}
    for stem, keymap in token_map.items():
        d = {}
        for k, (yt, nt, group) in keymap.items():
            yp = prices.get(yt)
            np_ = prices.get(nt)
            if not yp:
                continue
            d[k] = (group, Q(yp.get("bid"), yp.get("ask"),
                             (np_ or {}).get("bid"), (np_ or {}).get("ask")))
        out[stem] = d
    return out


def label_key(k) -> str:
    fam = k[0]
    rest = k[1:]
    pretty = {"ML": "Win", "2H_ML": "2H Win", "SPREAD": "Spread", "2H_SPREAD": "2H Spread",
              "TOTAL": "Total", "2H_TOTAL": "2H Total", "TTOTAL": "Team Total",
              "2H_TTOTAL": "2H Team Total", "BTTS": "BTTS", "2H_BTTS": "2H BTTS",
              "SCORE": "Score", "CORNERS": "Corners", "TCORNERS": "Team Corners"}.get(fam, fam)
    return f"{pretty} {' '.join(str(x) for x in rest if x is not None)}".strip()


VENUE = {"K": "Kalshi", "P": "Polymarket"}


def portfolio_ev(yv, nv, buy_yes, buy_no, bankroll=100.0):
    """Split ``bankroll`` across the two legs of a cross-venue lock.

    Buy equal contracts Q of YES (@yv) and NO (@nv) so exactly one leg pays $1.
    Returns (composition, ev_dollars) or (None, None) when there is no edge.
    composition: {'k':$ on Kalshi, 'p':$ on Polymarket, 'contracts':Q,
                  'legs':'YES@<venue> + NO@<venue>'}.
    """
    if yv is None or nv is None:
        return None, None
    denom = yv + nv
    if denom <= 0 or denom >= 1.0:  # no lock (>=1 means no positive edge)
        return None, None
    q = bankroll / denom
    d_yes, d_no = q * yv, q * nv
    k = (d_yes if buy_yes == "K" else 0.0) + (d_no if buy_no == "K" else 0.0)
    p = (d_yes if buy_yes == "P" else 0.0) + (d_no if buy_no == "P" else 0.0)
    comp = {"k": round(k, 2), "p": round(p, 2), "contracts": round(q, 1),
            "legs": f"YES@{VENUE[buy_yes]} + NO@{VENUE[buy_no]}"}
    return comp, round(q - bankroll, 2)  # guaranteed profit on the bankroll


def pick_upcoming(games, opps):
    """The live-or-next fixture: soonest kickoff still within ~2.5h of now."""
    now = dt.datetime.now(dt.timezone.utc)

    def ko(g):
        try:
            s = g.kickoff if "T" in (g.kickoff or "") else (g.kickoff or "") + "T12:00:00+00:00"
            return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return now + dt.timedelta(days=999)

    if not games:
        return None
    ordered = sorted(games, key=ko)
    g = next((x for x in ordered if ko(x) >= now - dt.timedelta(hours=2.5)), ordered[0])
    return {
        "game": g.title, "stem": g.stem, "kick": g.kickoff, "est": g.est,
        "kickoff_ts": ko(g).timestamp(),
        "opps": [o for o in opps if o["stem"] == g.stem],  # already sorted by edge
    }


def compute(games, kdata, pdata):
    opps = []
    game_rows = []
    for g in games:
        K = kdata.get(g.stem, {})
        P = pdata.get(g.stem, {})
        keys = set(K) | set(P)
        gmax = 0.0
        n_both = 0
        for k in keys:
            ksub, kq = K.get(k, (None, Q()))
            psub, pq = P.get(k, (None, Q()))
            if k not in K or k not in P:
                continue
            n_both += 1
            # mid-price divergence — only meaningful when BOTH books are tight.
            # A wide spread (e.g. Kalshi 0.01/0.25 on a dead score line) makes the
            # mid fictitious, so we suppress divergence there to avoid false signals.
            wide = (kq.spread or 0) > WIDE_SPREAD or (pq.spread or 0) > WIDE_SPREAD
            div = None
            if kq.mid is not None and pq.mid is not None and not wide:
                div = round(kq.mid - pq.mid, 4)
            # lockable arb edge: buy YES cheaper venue, NO cheaper venue
            ya = [(v, "K") for v in [kq.ya] if v is not None] + [(v, "P") for v in [pq.ya] if v is not None]
            na = [(v, "K") for v in [kq.na] if v is not None] + [(v, "P") for v in [pq.na] if v is not None]
            edge = None
            buy_yes = buy_no = None
            comp = ev = None
            if ya and na:
                yv, ys = min(ya)
                nv, ns = min(na)
                edge = round(1.0 - (yv + nv), 4)
                buy_yes, buy_no = ys, ns
                comp, ev = portfolio_ev(yv, nv, ys, ns)
            score = max(edge or -9, abs(div) if div is not None else -9)
            if score > gmax:
                gmax = score
            opps.append({
                "game": g.title, "stem": g.stem, "kick": g.kickoff,
                "market": label_key(k),
                "k_bid": kq.yb, "k_ask": kq.ya, "p_bid": pq.yb, "p_ask": pq.ya,
                "k_spread": kq.spread, "p_spread": pq.spread,
                "div": div, "edge": edge,
                "buy_yes": buy_yes, "buy_no": buy_no,
                "comp": comp, "ev": ev,
            })
        game_rows.append({"game": g.title, "stem": g.stem, "kick": g.kickoff, "est": g.est,
                          "aligned": n_both, "max": round(gmax, 4)})
    opps.sort(key=lambda o: (o["edge"] if o["edge"] is not None else -9,
                             abs(o["div"]) if o["div"] is not None else -9), reverse=True)
    game_rows.sort(key=lambda r: r["max"], reverse=True)
    upcoming = pick_upcoming(games, opps)
    return opps, game_rows, upcoming


# --------------------------------------------------------------------------- #
# sweeper thread + server
# --------------------------------------------------------------------------- #
class Sweeper(threading.Thread):
    def __init__(self, horizon_hours: float | None = 48.0):
        super().__init__(daemon=True)
        self.horizon_hours = horizon_hours
        self.client = PolymarketClient()
        self.lock = threading.Lock()
        self.snapshot = {"ts": 0, "cycle_ms": 0, "games": [], "opportunities": [],
                         "upcoming": None, "error": None}
        self._token_map = {}
        self._meta_ts = 0.0
        self._games: list[Game] = []

    def cycle(self):
        t0 = time.time()
        games = discover_games(self.horizon_hours)
        if not games:
            return
        self._games = games
        if time.time() - self._meta_ts > META_TTL or not self._token_map:
            self._token_map = build_poly_meta(self.client, games)
            self._meta_ts = time.time()
        # run both venues' price fetches concurrently
        with ThreadPoolExecutor(max_workers=2) as ex:
            fk = ex.submit(fetch_kalshi, games)
            fp = ex.submit(fetch_poly, self.client, self._token_map)
            kdata, pdata = fk.result(), fp.result()
        opps, game_rows, upcoming = compute(games, kdata, pdata)
        with self.lock:
            self.snapshot = {
                "ts": time.time(), "cycle_ms": int((time.time() - t0) * 1000),
                "games": game_rows, "opportunities": opps, "upcoming": upcoming,
                "error": None, "n_games": len(games),
            }

    def run(self):
        while True:
            try:
                self.cycle()
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.snapshot = {**self.snapshot, "error": f"{type(exc).__name__}: {exc}"}
            time.sleep(0.25)

    def get(self):
        with self.lock:
            return dict(self.snapshot)


SWEEPER: Sweeper | None = None


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # silence
        pass

    def do_GET(self):
        if self.path.startswith("/data"):
            body = json.dumps(SWEEPER.get()).encode()  # type: ignore[union-attr]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        body = PAGE.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


PAGE = r"""<!doctype html><html><head><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1">
<title>Kalshi x Polymarket WC Arb</title>
<style>
:root{color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;background:#0b0e14;color:#cdd6f4;font:12px/1.35 ui-monospace,SFMono-Regular,Menlo,monospace}
header{padding:10px 16px;background:#11151f;border-bottom:1px solid #1f2535;display:flex;gap:16px;align-items:baseline;flex-wrap:wrap}
h1{font-size:14px;margin:0;color:#89b4fa}
.muted{color:#6c7086}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:#a6e3a1;margin-right:5px}
.stale .dot{background:#f38ba8}
section{padding:6px 16px 24px}
h2{font-size:11px;color:#9399b2;text-transform:uppercase;letter-spacing:.08em;margin:16px 0 6px}
.feature{margin:10px 16px 0;padding:12px 14px;background:#101725;border:1px solid #21304a;border-radius:8px}
.feature .ttl{font-size:16px;color:#cdd6f4;font-weight:700}
.feature .meta{color:#9399b2;margin-top:2px}
.live{color:#f38ba8;font-weight:700}
.wrap{overflow-x:auto;border:1px solid #1b2233;border-radius:6px;margin-top:8px}
table{border-collapse:collapse;width:100%;table-layout:fixed}
#upcoming{min-width:1180px}#opps{min-width:1320px}#games{min-width:560px}
th,td{padding:4px 8px;text-align:right;white-space:nowrap;border-bottom:1px solid #181d2a;overflow:hidden;text-overflow:ellipsis}
thead th{position:sticky;top:0;background:#11151f;color:#9399b2;font-weight:600;z-index:1}
td.l,th.l{text-align:left}
.grp{border-left:1px solid #283044}
.c-num{width:4.6%}.c-div{width:5%}.c-edge{width:5.5%}.c-play{width:13%}.c-port{width:13%}.c-ev{width:7%}
#opps col.c-game{width:12%}#opps col.c-mkt{width:9%}
#upcoming col.c-mkt{width:12%}#upcoming col.c-num{width:5%}#upcoming col.c-play{width:14%}#upcoming col.c-port{width:15%}
#games col.c-game{width:42%}#games col.c-kick{width:30%}#games col.c-al{width:14%}#games col.c-max{width:14%}
.edge-pos{color:#a6e3a1;font-weight:700}
.edge-big{background:#1e3a26;color:#a6e3a1;font-weight:700}
.edge-neg{color:#6c7086}
.div-hot{color:#f9e2af;font-weight:700}
.buy{color:#94e2d5;font-size:11px}
.ev-pos{color:#a6e3a1;font-weight:700}
tbody tr:hover td{background:#141a27}
.k{color:#89b4fa}.p{color:#f5c2e7}
.sub{font-size:10px;color:#6c7086;font-weight:600}
.empty{color:#6c7086;padding:8px 4px}
</style></head><body>
<header>
  <h1>⚽ Kalshi <span class=muted>×</span> Polymarket — World Cup Arb</h1>
  <span id=status class=stale><span class=dot></span><span id=age>connecting…</span></span>
  <span class=muted>games <b id=ng>–</b> · cycle <b id=cyc>–</b>ms · <span class=k>K Kalshi</span> / <span class=p>P Polymarket</span> · portfolio sized on $100</span>
  <span class=muted id=err></span>
</header>
<section style="padding-top:12px">
  <h2 style="margin-top:0">⏱ Upcoming game — every market, ranked</h2>
  <div class=feature>
    <div class=ttl id=upg>—</div>
    <div class=meta id=upk></div>
  </div>
  <div class=wrap><table id=upcoming>
    <colgroup>
      <col class=c-mkt>
      <col class=c-num><col class=c-num><col class=c-num><col class=c-num><col class=c-num><col class=c-num>
      <col class=c-div><col class=c-edge><col class=c-play><col class=c-port><col class=c-ev>
    </colgroup>
    <thead>
      <tr>
        <th class=l rowspan=2>Market</th>
        <th class=grp colspan=2>Bid</th><th class=grp colspan=2>Ask</th><th class=grp colspan=2>Spread</th>
        <th rowspan=2>Diverg.</th><th rowspan=2>Edge</th>
        <th class="l grp" rowspan=2>Play</th><th class="l" rowspan=2 title="$100 bankroll split across venues">Portfolio /$100</th>
        <th rowspan=2 title="Locked profit on the $100 split">EV</th>
      </tr>
      <tr>
        <th class="grp sub k">K</th><th class="sub p">P</th>
        <th class="grp sub k">K</th><th class="sub p">P</th>
        <th class="grp sub k">K</th><th class="sub p">P</th>
      </tr>
    </thead><tbody></tbody>
  </table></div>

  <h2>Top opportunities (all games) — ranked by lockable edge, then |divergence|</h2>
  <div class=wrap><table id=opps>
    <colgroup>
      <col class=c-game><col class=c-mkt>
      <col class=c-num><col class=c-num><col class=c-num><col class=c-num><col class=c-num><col class=c-num>
      <col class=c-div><col class=c-edge><col class=c-play><col class=c-port><col class=c-ev>
    </colgroup>
    <thead>
      <tr>
        <th class=l rowspan=2>Game</th><th class=l rowspan=2>Market</th>
        <th class=grp colspan=2>Bid</th><th class=grp colspan=2>Ask</th><th class=grp colspan=2>Spread</th>
        <th rowspan=2>Diverg.</th><th rowspan=2>Edge</th>
        <th class="l grp" rowspan=2>Play</th><th class="l" rowspan=2 title="$100 bankroll split across venues">Portfolio /$100</th>
        <th rowspan=2 title="Locked profit on the $100 split">EV</th>
      </tr>
      <tr>
        <th class="grp sub k">K</th><th class="sub p">P</th>
        <th class="grp sub k">K</th><th class="sub p">P</th>
        <th class="grp sub k">K</th><th class="sub p">P</th>
      </tr>
    </thead><tbody></tbody>
  </table></div>

  <h2>Games — by max cross-venue gap</h2>
  <div class=wrap><table id=games>
    <colgroup><col class=c-game><col class=c-kick><col class=c-al><col class=c-max></colgroup>
    <thead><tr><th class=l>Game</th><th class=l>Kickoff (UTC)</th><th>Aligned mkts</th><th>Max gap</th></tr></thead>
    <tbody></tbody>
  </table></div>
</section>
<script>
const f=(x)=>x===null||x===undefined?'·':(x*1).toFixed(2);
const pct=x=>x===null||x===undefined?'·':((x*100>=0?'+':'')+(x*100).toFixed(1)+'%');
const esc=s=>(s||'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
const fmtKick=(s,est)=>(est?'~':'')+(s||'').replace('T',' ').replace('Z','').replace('+00:00','').slice(0,16)+' UTC';
function edgeCls(e){if(e===null||e===undefined)return 'edge-neg';if(e>=0.02)return 'edge-big';if(e>0)return 'edge-pos';return 'edge-neg';}
function metric(o){
  const divHot=(o.div!==null&&Math.abs(o.div)>=0.03)?'div-hot':'';
  const legs=o.comp?o.comp.legs:'';
  const port=o.comp?('K $'+o.comp.k.toFixed(2)+' / P $'+o.comp.p.toFixed(2)):'·';
  const ev=(o.ev!==null&&o.ev!==undefined)?('+$'+o.ev.toFixed(2)):'·';
  return `<td class=l title="${esc(o.market)}">${esc(o.market)}</td>
    <td class="grp k">${f(o.k_bid)}</td><td class=p>${f(o.p_bid)}</td>
    <td class="grp k">${f(o.k_ask)}</td><td class=p>${f(o.p_ask)}</td>
    <td class="grp">${f(o.k_spread)}</td><td>${f(o.p_spread)}</td>
    <td class="${divHot}">${pct(o.div)}</td>
    <td class="${edgeCls(o.edge)}">${pct(o.edge)}</td>
    <td class="l grp buy">${esc(legs)}</td>
    <td class="l">${port}</td>
    <td class="${(o.ev||0)>0?'ev-pos':''}">${ev}</td>`;
}
const rowG=o=>`<tr><td class=l title="${esc(o.game)}">${esc(o.game)}</td>${metric(o)}</tr>`;
const rowU=o=>`<tr>${metric(o)}</tr>`;
function countdown(u){
  if(!u||!u.kickoff_ts)return '';
  const s=u.kickoff_ts-Date.now()/1000;
  if(s>0){const h=Math.floor(s/3600),m=Math.floor((s%3600)/60);return 'kicks off in '+(h>0?h+'h ':'')+m+'m';}
  const mins=Math.floor(-s/60);
  return mins<150?('<span class=live>● LIVE</span> · '+mins+"' elapsed"):'in progress / finished';
}
async function tick(){
 try{
  const d=await (await fetch('/data',{cache:'no-store'})).json();
  const age=d.ts?((Date.now()/1000-d.ts)):999;
  document.getElementById('age').textContent=d.ts?('updated '+age.toFixed(1)+'s ago'):'no data yet';
  document.getElementById('status').className=age<8?'':'stale';
  document.getElementById('ng').textContent=d.n_games??'–';
  document.getElementById('cyc').textContent=d.cycle_ms??'–';
  document.getElementById('err').textContent=d.error?('⚠ '+d.error):'';
  const u=d.upcoming;
  document.getElementById('upg').textContent=u?u.game:'—';
  document.getElementById('upk').innerHTML=u?(fmtKick(u.kick,u.est)+(u.est?' (est.)':'')+' · '+countdown(u)+' · '+((u.opps||[]).length)+' aligned markets'):'';
  document.querySelector('#upcoming tbody').innerHTML=(u&&u.opps&&u.opps.length)?u.opps.map(rowU).join(''):'<tr><td class=empty colspan=12>no aligned markets yet</td></tr>';
  document.querySelector('#opps tbody').innerHTML=(d.opportunities||[]).slice(0,40).map(rowG).join('');
  document.querySelector('#games tbody').innerHTML=(d.games||[]).map(g=>`<tr><td class=l title="${esc(g.game)}">${esc(g.game)}</td><td class=l>${fmtKick(g.kick,g.est)}</td><td>${g.aligned}</td><td class="${g.max>=0.02?'edge-pos':''}">${pct(g.max)}</td></tr>`).join('');
 }catch(e){document.getElementById('age').textContent='fetch error';}
}
setInterval(tick,1000);tick();
</script></body></html>"""


def main():
    global SWEEPER
    ap = argparse.ArgumentParser()
    # On a cloud host ($PORT is set) bind 0.0.0.0 automatically; locally stay on loopback.
    ap.add_argument("--host", default=("0.0.0.0" if os.environ.get("PORT") else "127.0.0.1"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8800")))
    ap.add_argument("--hours", type=float, default=48.0,
                    help="only sweep games kicking off within N hours (0 = all open)")
    ap.add_argument("--once", action="store_true", help="run one sweep, print JSON, exit")
    args = ap.parse_args()

    SWEEPER = Sweeper(horizon_hours=args.hours or None)
    if args.once:
        SWEEPER.cycle()
        print(json.dumps(SWEEPER.get(), indent=2, default=str))
        return
    SWEEPER.start()
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"arb dashboard → http://{args.host}:{args.port}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
