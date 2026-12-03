# Copyright 2023-present Coinbase Global, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from typing import Any

import pandas as pd

from prime_client import DEFAULT_PRODUCT_ID, WS_URI, PrimeConfig, PrimeFeedClient

ORDERBOOK_COLUMNS = ["side", "px", "qty", "total"]
_ZERO = Decimal("0")


@dataclass(frozen=True)
class AggLevelConfig:
    min_val: float
    max_val: float
    step: float
    default: float


@dataclass(frozen=True)
class OrderBookSummary:
    best_bid: Decimal | None = None
    best_ask: Decimal | None = None
    mid_price: Decimal | None = None
    spread: Decimal | None = None
    spread_bps: float | None = None


@dataclass(frozen=True)
class OrderBookSnapshot:
    product_id: str
    status: str
    df: pd.DataFrame
    summary: OrderBookSummary
    last_updated: datetime | None
    update_count: int
    error: str | None = None
    version: int = 0


def compute_agg_level_config(
    product_id: str,
    price_increment: str | float | Decimal | None = None,
) -> AggLevelConfig:
    """Derive a sensible agg_level slider range from the product and its price tick."""
    inc = Decimal("0.01")
    if price_increment is not None:
        try:
            parsed = Decimal(str(price_increment))
            if parsed > _ZERO:
                inc = parsed
        except (InvalidOperation, ValueError):
            pass

    base = product_id.split("-")[0].upper()
    if base == "BTC":
        step = max(inc, Decimal("0.1"))
        return AggLevelConfig(float(step), max(float(step * 1000), 100.0), float(step), 1.0)
    if base == "ETH":
        return AggLevelConfig(float(inc), max(float(inc * 2500), 25.0), float(inc), 0.1)
    return AggLevelConfig(float(inc), float(inc * 1000), float(inc), float(inc * 10))


class OrderBookProcessor:
    def __init__(self, snapshot: str | dict[str, Any] | None = None) -> None:
        self.bids: dict[Decimal, Decimal] = {}
        self.offers: dict[Decimal, Decimal] = {}
        if snapshot is not None:
            self.apply_update(snapshot)

    def apply_update(self, data: str | dict[str, Any]) -> None:
        payload = json.loads(data) if isinstance(data, str) else data
        if payload.get("channel") != "l2_data":
            return
        for event in payload.get("events", []):
            if event.get("type") == "snapshot":
                self.bids.clear()
                self.offers.clear()
            for level in event.get("updates", []):
                self._apply(level)

    def _apply(self, level: dict[str, Any]) -> None:
        side = level["side"]
        px = Decimal(str(level["px"]))
        qty = Decimal(str(level["qty"]))
        if side == "bid":
            book = self.bids
        elif side in {"offer", "ask"}:
            book = self.offers
        else:
            raise ValueError(f"Unsupported side: {side!r}")

        if qty <= _ZERO:
            book.pop(px, None)
        else:
            book[px] = qty

    def summary(self) -> OrderBookSummary:
        best_bid = max(self.bids) if self.bids else None
        best_ask = min(self.offers) if self.offers else None
        if best_bid is None or best_ask is None:
            return OrderBookSummary(best_bid=best_bid, best_ask=best_ask)
        spread = best_ask - best_bid
        mid = (best_bid + best_ask) / Decimal("2")
        spread_bps = float((spread / mid) * Decimal("10000")) if mid > _ZERO else None
        return OrderBookSummary(best_bid, best_ask, mid, spread, spread_bps)

    def create_df(self, agg_level: str | float | Decimal, row_count: int = 50) -> pd.DataFrame:
        agg = Decimal(str(agg_level))
        if agg <= _ZERO:
            raise ValueError("agg_level must be positive")
        if row_count < 1:
            raise ValueError("row_count must be at least 1")

        asks = self._aggregate(self.offers, agg, ROUND_CEILING, reverse=False)
        bids = self._aggregate(self.bids, agg, ROUND_FLOOR, reverse=True)
        if not asks and not bids:
            return pd.DataFrame(columns=ORDERBOOK_COLUMNS)

        ask_limit = row_count // 2
        bid_limit = row_count - ask_limit
        closest_asks = asks[:ask_limit]
        closest_bids = bids[:bid_limit]
        if len(closest_asks) < ask_limit:
            closest_bids = bids[: row_count - len(closest_asks)]
        elif len(closest_bids) < bid_limit:
            closest_asks = asks[: row_count - len(closest_bids)]

        ask_rows = self._to_rows("ask", closest_asks)
        ask_rows.reverse()
        bid_rows = self._to_rows("bid", closest_bids)
        return pd.DataFrame(ask_rows + bid_rows, columns=ORDERBOOK_COLUMNS)

    @staticmethod
    def _aggregate(
        levels: dict[Decimal, Decimal],
        agg: Decimal,
        rounding: str,
        *,
        reverse: bool,
    ) -> list[tuple[Decimal, Decimal]]:
        buckets: dict[Decimal, Decimal] = {}
        for px, qty in levels.items():
            if qty > _ZERO:
                bucket = (px / agg).to_integral_value(rounding=rounding) * agg
                buckets[bucket] = buckets.get(bucket, _ZERO) + qty
        return sorted(buckets.items(), key=lambda item: item[0], reverse=reverse)

    @staticmethod
    def _to_rows(side: str, levels: list[tuple[Decimal, Decimal]]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        running = _ZERO
        for px, qty in levels:
            running += qty
            rows.append({"side": side, "px": float(px), "qty": float(qty), "total": float(running)})
        return rows


class OrderBookStream:
    """Ingests live L2 feed messages into an in-memory ``OrderBookProcessor``."""

    def __init__(self, config: PrimeConfig | None, *, uri: str = WS_URI) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._processor: OrderBookProcessor | None = None
        self._product_id = DEFAULT_PRODUCT_ID
        self._active_product: str | None = None
        self._status = "disconnected"
        self._error: str | None = None
        self._last_updated: datetime | None = None
        self._update_count = 0
        self._version = 0
        self._stopped = False

        self._feed = PrimeFeedClient(
            config,
            on_message=self.ingest,
            on_status=self._set_status,
            uri=uri,
        )

    def set_product(self, product_id: str) -> None:
        with self._lock:
            if product_id == self._active_product and not self._stopped:
                return
            self._stopped = False
            self._product_id = product_id
            self._active_product = product_id
            self._processor = None
            self._last_updated = None
            self._update_count = 0
            self._error = None
            self._notify_locked()
        self._feed.set_product(product_id)

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
            self._active_product = None
            self._notify_locked()
        self._feed.stop()

    @property
    def stopped(self) -> bool:
        with self._lock:
            return self._stopped

    def ingest(self, product_id: str, payload: dict[str, Any]) -> None:
        with self._lock:
            if self._product_id != product_id:
                return
            if self._processor is None:
                self._processor = OrderBookProcessor(payload)
            else:
                self._processor.apply_update(payload)
            self._status = "connected"
            self._error = None
            self._last_updated = datetime.now(UTC)
            self._update_count += 1
            self._notify_locked()

    def wait_for_update(self, last_version: int, timeout: float = 0.25) -> int:
        with self._cond:
            self._cond.wait_for(
                lambda: self._version != last_version or self._stopped,
                timeout=timeout,
            )
            return self._version

    def snapshot(self, agg_level: str | float, row_count: int) -> OrderBookSnapshot:
        with self._lock:
            df = (
                self._processor.create_df(agg_level, row_count)
                if self._processor is not None
                else pd.DataFrame(columns=ORDERBOOK_COLUMNS)
            )
            summary = (
                self._processor.summary() if self._processor is not None else OrderBookSummary()
            )
            return OrderBookSnapshot(
                product_id=self._product_id,
                status=self._status,
                df=df,
                summary=summary,
                last_updated=self._last_updated,
                update_count=self._update_count,
                error=self._error,
                version=self._version,
            )

    def _set_status(self, product_id: str, status: str, error: str | None) -> None:
        with self._lock:
            if self._product_id != product_id and status != "disconnected":
                return
            self._status = status
            self._error = error
            self._notify_locked()

    def _notify_locked(self) -> None:
        self._version += 1
        self._cond.notify_all()
