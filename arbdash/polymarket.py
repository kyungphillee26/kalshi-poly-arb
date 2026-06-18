from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Iterable
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

@dataclass(frozen=True)
class Quote:
    """Best bid/ask for a binary outcome, as probabilities in [0, 1]."""

    bid_prob: float | None
    ask_prob: float | None
    ask_size: int = 0

    @property
    def spread(self) -> float | None:
        if self.bid_prob is None or self.ask_prob is None:
            return None
        return self.ask_prob - self.bid_prob


GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
CLOB_BASE_URL = "https://clob.polymarket.com"
DEFAULT_USER_AGENT = "kalshi-auto-bot/0.1 (+https://docs.polymarket.com)"


class PolymarketAPIError(RuntimeError):
    def __init__(self, status_code: int, body: str):
        super().__init__(f"Polymarket API error {status_code}: {body}")
        self.status_code = status_code
        self.body = body


@dataclass(frozen=True)
class PolymarketOutcomeToken:
    outcome: str
    token_id: str
    gamma_price: float | None = None


@dataclass(frozen=True)
class PolymarketMarket:
    id: str
    question: str
    slug: str
    condition_id: str
    tokens: tuple[PolymarketOutcomeToken, ...]
    active: bool
    closed: bool
    accepting_orders: bool
    enable_order_book: bool
    end_date: str | None = None
    category: str | None = None
    volume: float | None = None
    liquidity: float | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_gamma(cls, market: dict[str, Any]) -> "PolymarketMarket":
        outcomes = _string_list(market.get("outcomes"))
        token_ids = _string_list(market.get("clobTokenIds"))
        prices = _float_list(market.get("outcomePrices"))
        tokens = tuple(
            PolymarketOutcomeToken(
                outcome=outcome,
                token_id=token_id,
                gamma_price=prices[idx] if idx < len(prices) else None,
            )
            for idx, (outcome, token_id) in enumerate(zip(outcomes, token_ids, strict=False))
            if token_id
        )
        return cls(
            id=str(market.get("id", "")),
            question=str(market.get("question", "")),
            slug=str(market.get("slug", "")),
            condition_id=str(market.get("conditionId", "")),
            tokens=tokens,
            active=bool(market.get("active")),
            closed=bool(market.get("closed")),
            accepting_orders=bool(market.get("acceptingOrders")),
            enable_order_book=bool(market.get("enableOrderBook")),
            end_date=market.get("endDateIso") or market.get("endDate"),
            category=market.get("category"),
            volume=_float_or_none(market.get("volumeNum", market.get("volume"))),
            liquidity=_float_or_none(market.get("liquidityNum", market.get("liquidity"))),
            raw=market,
        )

    @property
    def is_tradeable(self) -> bool:
        return self.active and not self.closed and self.accepting_orders and self.enable_order_book

    def token_id_for(self, outcome: str) -> str | None:
        wanted = outcome.strip().lower()
        for token in self.tokens:
            if token.outcome.strip().lower() == wanted:
                return token.token_id
        return None


@dataclass(frozen=True)
class PolymarketBook:
    market: str
    token_id: str
    timestamp: str
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    min_order_size: float | None
    tick_size: float | None
    neg_risk: bool
    last_trade_price: float | None
    raw: dict[str, Any]

    @classmethod
    def from_clob(cls, data: dict[str, Any]) -> "PolymarketBook":
        return cls(
            market=str(data.get("market", "")),
            token_id=str(data.get("asset_id", "")),
            timestamp=str(data.get("timestamp", "")),
            bids=_book_levels(data.get("bids")),
            asks=_book_levels(data.get("asks")),
            min_order_size=_float_or_none(data.get("min_order_size")),
            tick_size=_float_or_none(data.get("tick_size")),
            neg_risk=bool(data.get("neg_risk")),
            last_trade_price=_float_or_none(data.get("last_trade_price")),
            raw=data,
        )

    def quote(self) -> Quote:
        best_bid = max((price for price, _ in self.bids), default=None)
        best_ask = min((price for price, _ in self.asks), default=None)
        ask_size = 0
        if best_ask is not None:
            ask_size = int(sum(size for price, size in self.asks if price == best_ask))
        return Quote(bid_prob=best_bid, ask_prob=best_ask, ask_size=ask_size)


@dataclass(frozen=True)
class PolymarketEvent:
    """A Gamma event groups every market for a single real-world happening.

    For a soccer match this is one event per market family (moneyline,
    spreads/totals, halftime, exact score, corners, player props, ...), each
    holding the individual yes/no markets as ``markets``.
    """

    id: str
    slug: str
    title: str
    markets: tuple[PolymarketMarket, ...]
    active: bool
    closed: bool
    neg_risk: bool
    volume: float | None = None
    liquidity: float | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_gamma(cls, event: dict[str, Any]) -> "PolymarketEvent":
        markets = tuple(
            PolymarketMarket.from_gamma(market) for market in event.get("markets", []) or []
        )
        return cls(
            id=str(event.get("id", "")),
            slug=str(event.get("slug", "")),
            title=str(event.get("title", "")),
            markets=markets,
            active=bool(event.get("active")),
            closed=bool(event.get("closed")),
            neg_risk=bool(event.get("negRisk")),
            volume=_float_or_none(event.get("volume")),
            liquidity=_float_or_none(event.get("liquidity")),
            raw=event,
        )

    def tradeable_markets(self) -> tuple[PolymarketMarket, ...]:
        return tuple(market for market in self.markets if market.is_tradeable)


class PolymarketClient:
    """Public Polymarket market-data client.

    Gamma is used for market discovery; CLOB is used for executable prices and
    order books. The methods here intentionally cover unauthenticated reads only.
    """

    def __init__(
        self,
        *,
        gamma_base_url: str = GAMMA_BASE_URL,
        clob_base_url: str = CLOB_BASE_URL,
        user_agent: str = DEFAULT_USER_AGENT,
        timeout: float = 15.0,
    ) -> None:
        self.gamma_base_url = gamma_base_url.rstrip("/")
        self.clob_base_url = clob_base_url.rstrip("/")
        self.user_agent = user_agent
        self.timeout = timeout

    def list_markets_keyset(
        self,
        *,
        limit: int = 100,
        after_cursor: str | None = None,
        closed: bool = False,
        order: str | None = None,
        ascending: bool | None = None,
        include_tag: bool | None = None,
        **filters: Any,
    ) -> dict[str, Any]:
        limit = max(1, min(limit, 100))
        query: dict[str, Any] = {"limit": limit, "closed": str(closed).lower()}
        if after_cursor:
            query["after_cursor"] = after_cursor
        if order:
            query["order"] = order
        if ascending is not None:
            query["ascending"] = str(ascending).lower()
        if include_tag is not None:
            query["include_tag"] = str(include_tag).lower()
        query.update({key: value for key, value in filters.items() if value is not None})
        return self._request_json("GET", self._gamma_url("/markets/keyset", query))

    def iter_markets(
        self,
        *,
        limit: int = 100,
        max_pages: int | None = None,
        tradeable_only: bool = False,
        **filters: Any,
    ) -> Iterable[PolymarketMarket]:
        cursor = None
        pages = 0
        while max_pages is None or pages < max_pages:
            data = self.list_markets_keyset(limit=limit, after_cursor=cursor, **filters)
            pages += 1
            for raw_market in data.get("markets", []) or []:
                market = PolymarketMarket.from_gamma(raw_market)
                if tradeable_only and not market.is_tradeable:
                    continue
                yield market
            cursor = data.get("next_cursor")
            if not cursor:
                break

    def get_market_by_slug(self, slug: str) -> PolymarketMarket:
        data = self._request_json("GET", self._gamma_url(f"/markets/slug/{slug}"))
        return PolymarketMarket.from_gamma(data)

    def get_event_by_slug(self, slug: str) -> PolymarketEvent:
        data = self._request_json("GET", self._gamma_url(f"/events/slug/{slug}"))
        return PolymarketEvent.from_gamma(data)

    def get_event_by_id(self, event_id: str | int) -> PolymarketEvent:
        data = self._request_json("GET", self._gamma_url(f"/events/{event_id}"))
        return PolymarketEvent.from_gamma(data)

    def list_events(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
        closed: bool | None = False,
        **filters: Any,
    ) -> list[PolymarketEvent]:
        query: dict[str, Any] = {"limit": max(1, min(limit, 500)), "offset": offset}
        if closed is not None:
            query["closed"] = str(closed).lower()
        query.update({key: value for key, value in filters.items() if value is not None})
        data = self._request_json("GET", self._gamma_url("/events", query))
        events = data if isinstance(data, list) else data.get("events", data.get("data", []))
        return [PolymarketEvent.from_gamma(event) for event in events or []]

    def search(self, query: str, *, limit_per_type: int = 20) -> dict[str, Any]:
        params = {"q": query, "limit_per_type": limit_per_type}
        return self._request_json("GET", self._gamma_url("/public-search", params))

    def find_match_events(
        self,
        *team_tokens: str,
        tag_id: int = 102232,
        max_pages: int = 10,
    ) -> list[PolymarketEvent]:
        """Return every open event whose slug contains all ``team_tokens``.

        Polymarket splits a single fixture across many events (moneyline,
        spreads/totals, halftime, corners, player props, ...). They share a
        slug stem like ``fifwc-uzb-col-2026-06-17``, so matching slug tokens is
        the reliable way to collect the full set.
        """

        wanted = [token.lower() for token in team_tokens]
        found: list[PolymarketEvent] = []
        for page in range(max_pages):
            batch = self.list_events(limit=100, offset=page * 100, tag_id=tag_id)
            for event in batch:
                slug = event.slug.lower()
                if all(token in slug for token in wanted):
                    found.append(event)
            if len(batch) < 100:
                break
        return found

    def get_market_by_token(self, token_id: str) -> dict[str, Any]:
        return self._request_json("GET", self._clob_url(f"/markets-by-token/{token_id}"))

    def get_orderbook(self, token_id: str) -> PolymarketBook:
        data = self._request_json("GET", self._clob_url("/book", {"token_id": token_id}))
        return PolymarketBook.from_clob(data)

    def get_quote(self, token_id: str) -> Quote:
        return self.get_orderbook(token_id).quote()

    def get_price(self, token_id: str, side: str) -> float | None:
        side = side.upper()
        if side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        data = self._request_json("GET", self._clob_url("/price", {"token_id": token_id, "side": side}))
        return _float_or_none(data.get("price"))

    def get_prices(self, requests: Iterable[tuple[str, str]]) -> dict[str, dict[str, float]]:
        pairs = [(token_id, side.upper()) for token_id, side in requests]
        for _, side in pairs:
            if side not in {"BUY", "SELL"}:
                raise ValueError("sides must be BUY or SELL")
        if not pairs:
            return {}
        query = {
            "token_ids": ",".join(token_id for token_id, _ in pairs),
            "sides": ",".join(side for _, side in pairs),
        }
        data = self._request_json("GET", self._clob_url("/prices", query))
        return {
            str(token_id): {str(side): float(price) for side, price in sides.items()}
            for token_id, sides in data.items()
        }

    def batch_prices(
        self, token_ids: Iterable[str], *, chunk: int = 200, workers: int = 8
    ) -> dict[str, dict[str, float]]:
        """Best bid/ask for many tokens via the CLOB POST /prices batch endpoint.

        Returns ``{token_id: {"bid": float, "ask": float}}``. The endpoint caps
        payload size (~400 side-entries), so requests are split into chunks and
        fetched concurrently. BUY/SELL labels map to book sides; we take min/max
        so bid<=ask regardless of label.
        """
        tokens = [str(t) for t in token_ids if t]
        chunks = [tokens[i : i + chunk] for i in range(0, len(tokens), chunk)]

        def fetch(batch: list[str]) -> dict[str, Any]:
            body: list[dict[str, str]] = []
            for token_id in batch:
                body.append({"token_id": token_id, "side": "BUY"})
                body.append({"token_id": token_id, "side": "SELL"})
            try:
                return self._request_json("POST", self._clob_url("/prices"), body=body)
            except PolymarketAPIError:
                return {}

        out: dict[str, dict[str, float]] = {}
        if not chunks:
            return out
        with ThreadPoolExecutor(max_workers=workers) as executor:
            for data in executor.map(fetch, chunks):
                for token_id, sides in (data or {}).items():
                    vals = [v for v in (_float_or_none(p) for p in sides.values()) if v is not None]
                    if vals:
                        out[str(token_id)] = {"bid": min(vals), "ask": max(vals)}
        return out

    def _gamma_url(self, path: str, query: dict[str, Any] | None = None) -> str:
        return _url(self.gamma_base_url, path, query)

    def _clob_url(self, path: str, query: dict[str, Any] | None = None) -> str:
        return _url(self.clob_base_url, path, query)

    def _request_json(
        self, method: str, url: str, *, body: Any = None, max_retries: int = 2
    ) -> dict[str, Any]:
        headers = {
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "User-Agent": self.user_agent,
        }
        payload = None
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        for attempt in range(max_retries + 1):
            try:
                request = Request(url, data=payload, headers=headers, method=method.upper())
                with urlopen(request, timeout=self.timeout) as response:
                    raw = response.read().decode("utf-8")
                return json.loads(raw) if raw else {}
            except HTTPError as exc:
                body = exc.read().decode("utf-8")
                if exc.code == 429 and attempt < max_retries:
                    time.sleep(0.25 * (2**attempt))
                    continue
                raise PolymarketAPIError(exc.code, body) from exc
        raise RuntimeError("unreachable request retry state")


def _url(base_url: str, path: str, query: dict[str, Any] | None = None) -> str:
    url = base_url.rstrip("/") + "/" + path.lstrip("/")
    if query:
        url += "?" + urlencode(query, doseq=True)
    return url


def _string_list(value: Any) -> list[str]:
    parsed = _jsonish(value)
    if isinstance(parsed, list):
        return [str(item) for item in parsed]
    if parsed in (None, ""):
        return []
    return [str(parsed)]


def _float_list(value: Any) -> list[float | None]:
    return [_float_or_none(item) for item in _string_list(value)]


def _jsonish(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    text = value.strip()
    if not text:
        return []
    if text[0] not in "[{":
        return value
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return value


def _float_or_none(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _book_levels(value: Any) -> tuple[tuple[float, float], ...]:
    out: list[tuple[float, float]] = []
    for item in value or []:
        price = _float_or_none((item or {}).get("price"))
        size = _float_or_none((item or {}).get("size"))
        if price is not None and size is not None:
            out.append((price, size))
    return tuple(out)
