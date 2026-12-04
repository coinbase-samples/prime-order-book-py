# Copyright 2026-present Coinbase Global, Inc.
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
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class MessageRecord:
    id: int
    received_at: datetime
    product_id: str
    payload_json: str


@dataclass(frozen=True)
class TopOfBookRecord:
    id: int
    ts: datetime
    product_id: str
    best_bid: Decimal | None
    best_ask: Decimal | None
    mid: Decimal | None
    spread: Decimal | None
    spread_bps: Decimal | None


@runtime_checkable
class OrderBookStore(Protocol):
    """Swappable storage interface for raw L2 messages and top-of-book snapshots."""

    def record_message(
        self,
        product_id: str,
        payload: str | dict[str, Any],
        *,
        received_at: datetime | None = None,
    ) -> MessageRecord | None: ...

    def record_top_of_book(
        self,
        product_id: str,
        *,
        best_bid: Decimal | None,
        best_ask: Decimal | None,
        mid: Decimal | None,
        spread: Decimal | None,
        spread_bps: Decimal | float | None,
        ts: datetime | None = None,
    ) -> TopOfBookRecord | None: ...

    def messages(
        self,
        product_id: str | None = None,
        *,
        limit: int | None = None,
    ) -> list[MessageRecord]: ...

    def top_of_book(
        self,
        product_id: str | None = None,
        *,
        limit: int | None = None,
    ) -> list[TopOfBookRecord]: ...

    def flush(self) -> None: ...

    def close(self) -> None: ...


def _to_decimal(value: Decimal | float | str | None) -> Decimal | None:
    if value is None:
        return None
    return value if isinstance(value, Decimal) else Decimal(str(value))


class InMemoryOrderBookStore:
    """Thread-safe bounded in-memory store for L2 messages and top-of-book records."""

    def __init__(self, *, max_messages: int = 1000, max_top_of_book: int = 1000) -> None:
        if max_messages < 1:
            raise ValueError("max_messages must be at least 1")
        if max_top_of_book < 1:
            raise ValueError("max_top_of_book must be at least 1")
        self._lock = threading.Lock()
        self._messages: deque[MessageRecord] = deque(maxlen=max_messages)
        self._top_of_book: deque[TopOfBookRecord] = deque(maxlen=max_top_of_book)
        self._message_seq = 0
        self._top_seq = 0
        self._flush_count = 0
        self._closed = False

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    @property
    def message_count(self) -> int:
        with self._lock:
            return self._message_seq

    @property
    def top_of_book_count(self) -> int:
        with self._lock:
            return self._top_seq

    @property
    def flush_count(self) -> int:
        with self._lock:
            return self._flush_count

    def record_message(
        self,
        product_id: str,
        payload: str | dict[str, Any],
        *,
        received_at: datetime | None = None,
    ) -> MessageRecord | None:
        payload_json = (
            payload if isinstance(payload, str) else json.dumps(payload, separators=(",", ":"))
        )
        ts = received_at or datetime.now(UTC)
        with self._lock:
            if self._closed:
                return None
            self._message_seq += 1
            record = MessageRecord(
                id=self._message_seq,
                received_at=ts,
                product_id=product_id,
                payload_json=payload_json,
            )
            self._messages.append(record)
            return record

    def record_top_of_book(
        self,
        product_id: str,
        *,
        best_bid: Decimal | None,
        best_ask: Decimal | None,
        mid: Decimal | None,
        spread: Decimal | None,
        spread_bps: Decimal | float | None,
        ts: datetime | None = None,
    ) -> TopOfBookRecord | None:
        now = ts or datetime.now(UTC)
        with self._lock:
            if self._closed:
                return None
            self._top_seq += 1
            record = TopOfBookRecord(
                id=self._top_seq,
                ts=now,
                product_id=product_id,
                best_bid=_to_decimal(best_bid),
                best_ask=_to_decimal(best_ask),
                mid=_to_decimal(mid),
                spread=_to_decimal(spread),
                spread_bps=_to_decimal(spread_bps),
            )
            self._top_of_book.append(record)
            return record

    def messages(
        self,
        product_id: str | None = None,
        *,
        limit: int | None = None,
    ) -> list[MessageRecord]:
        with self._lock:
            items = (
                [m for m in self._messages if m.product_id == product_id]
                if product_id is not None
                else list(self._messages)
            )
        if limit is not None:
            return items[-limit:] if limit > 0 else []
        return items

    def top_of_book(
        self,
        product_id: str | None = None,
        *,
        limit: int | None = None,
    ) -> list[TopOfBookRecord]:
        with self._lock:
            items = (
                [t for t in self._top_of_book if t.product_id == product_id]
                if product_id is not None
                else list(self._top_of_book)
            )
        if limit is not None:
            return items[-limit:] if limit > 0 else []
        return items

    def flush(self) -> None:
        with self._lock:
            self._flush_count += 1

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._flush_count += 1
            self._closed = True
