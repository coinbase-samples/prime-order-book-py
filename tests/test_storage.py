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

import threading
from decimal import Decimal

import pytest

from storage import InMemoryOrderBookStore, OrderBookStore


def test_in_memory_store_records_bounds_and_decimal_precision() -> None:
    store = InMemoryOrderBookStore(max_messages=2, max_top_of_book=2)
    assert isinstance(store, OrderBookStore)

    for idx in range(3):
        rec = store.record_message("ETH-USD", {"seq": idx})
        assert rec is not None
        assert rec.id == idx + 1

    assert store.message_count == 3
    msgs = store.messages("ETH-USD")
    assert [m.id for m in msgs] == [2, 3]
    assert store.messages("ETH-USD", limit=1)[0].id == 3
    assert store.messages("BTC-USD") == []

    bid = Decimal("2000.123456789012345678")
    ask = Decimal("2000.223456789012345678")
    mid = Decimal("2000.173456789012345678")
    spread = Decimal("0.100000000000000000")
    for _ in range(3):
        top = store.record_top_of_book(
            "ETH-USD",
            best_bid=bid,
            best_ask=ask,
            mid=mid,
            spread=spread,
            spread_bps=0.49995,
        )
        assert top is not None

    assert store.top_of_book_count == 3
    tops = store.top_of_book("ETH-USD")
    assert len(tops) == 2
    assert tops[-1].best_bid == bid
    assert tops[-1].best_ask == ask
    assert tops[-1].mid == mid
    assert tops[-1].spread == spread
    assert tops[-1].spread_bps == Decimal("0.49995")


def test_in_memory_store_flush_close_and_validation() -> None:
    with pytest.raises(ValueError, match="max_messages"):
        InMemoryOrderBookStore(max_messages=0)
    with pytest.raises(ValueError, match="max_top_of_book"):
        InMemoryOrderBookStore(max_top_of_book=0)

    store = InMemoryOrderBookStore()
    store.flush()
    assert store.flush_count == 1
    assert not store.closed

    store.close()
    assert store.closed
    assert store.flush_count == 2
    store.close()
    assert store.flush_count == 2

    assert store.record_message("ETH-USD", {"a": 1}) is None
    assert (
        store.record_top_of_book(
            "ETH-USD",
            best_bid=Decimal("1"),
            best_ask=Decimal("2"),
            mid=Decimal("1.5"),
            spread=Decimal("1"),
            spread_bps=None,
        )
        is None
    )


def test_in_memory_store_thread_safety() -> None:
    store = InMemoryOrderBookStore(max_messages=200)

    def writer(worker_id: int) -> None:
        for i in range(25):
            store.record_message("BTC-USD", {"worker": worker_id, "i": i})

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=2.0)

    assert store.message_count == 100
    assert len(store.messages("BTC-USD")) == 100
