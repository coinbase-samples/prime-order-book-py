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

import json
import logging
import threading
import time
from decimal import Decimal

import pytest

from orderbook import (
    OrderBookProcessor,
    OrderBookStream,
    compute_agg_level_config,
    compute_display_precision,
    format_price,
)
from prime_client import PrimeConfig
from storage import InMemoryOrderBookStore


def _msg(event_type: str, updates: list[dict[str, str]], channel: str = "l2_data") -> str:
    return json.dumps({"channel": channel, "events": [{"type": event_type, "updates": updates}]})


def test_snapshot_update_and_summary() -> None:
    book = OrderBookProcessor(
        _msg(
            "snapshot",
            [
                {"side": "bid", "px": "100.00", "qty": "2"},
                {"side": "offer", "px": "100.50", "qty": "3"},
            ],
        )
    )
    book.apply_update(
        _msg(
            "update",
            [
                {"side": "bid", "px": "100.00", "qty": "0"},
                {"side": "bid", "px": "100.25", "qty": "4"},
            ],
        )
    )
    s = book.summary()
    assert s.best_bid == Decimal("100.25")
    assert s.best_ask == Decimal("100.50")
    assert s.mid_price == Decimal("100.375")
    assert s.spread == Decimal("0.25")


def test_aggregate_and_row_count() -> None:
    book = OrderBookProcessor(
        _msg(
            "snapshot",
            [
                {"side": "bid", "px": "100.12", "qty": "1"},
                {"side": "bid", "px": "100.18", "qty": "2"},
                {"side": "offer", "px": "100.21", "qty": "1.5"},
                {"side": "offer", "px": "100.29", "qty": "2.5"},
            ],
        )
    )
    df = book.create_df(agg_level=0.1, row_count=10)
    assert list(df["side"]) == ["ask", "bid"]
    assert list(df["px"]) == pytest.approx([100.3, 100.1])
    assert list(df["qty"]) == pytest.approx([4.0, 3.0])

    with pytest.raises(ValueError, match="agg_level"):
        book.create_df(agg_level=0)


def test_dynamic_agg_level_and_display_helpers() -> None:
    btc = compute_agg_level_config("BTC-USD", "0.01")
    eth = compute_agg_level_config("ETH-USD", "0.01")
    doge = compute_agg_level_config("DOGE-USD", "0.0001")
    assert btc.max_val > eth.max_val > doge.max_val
    assert btc.min_val <= btc.default <= btc.max_val
    assert doge.min_val <= doge.default <= doge.max_val

    assert compute_display_precision("0.01", 0.1) == (2, 1)
    assert compute_display_precision("0.0001", 0.001) == (4, 3)
    assert format_price(None, 2) == "—"
    assert format_price(Decimal("2500.5"), 2) == "2,500.50"


def test_stream_ingests_and_wakes_waiter() -> None:
    store = InMemoryOrderBookStore()
    stream = OrderBookStream(PrimeConfig("AK", "SK", "PP", "SVC"), store=store)
    v0 = stream.snapshot(0.1, 10).version
    payload = json.loads(
        _msg(
            "snapshot",
            [
                {"side": "bid", "px": "2000.00", "qty": "1"},
                {"side": "offer", "px": "2000.50", "qty": "2"},
            ],
        )
    )

    def push() -> None:
        time.sleep(0.05)
        stream.ingest("ETH-USD", payload)

    t = threading.Thread(target=push, daemon=True)
    t.start()
    v1 = stream.wait_for_update(v0, timeout=2.0)
    t.join(timeout=1.0)
    assert v1 > v0
    assert len(stream.snapshot(0.1, 10).df) == 2
    assert store.message_count == 1
    assert store.top_of_book_count == 1
    assert store.top_of_book("ETH-USD")[0].best_bid == Decimal("2000.00")

    stream.stop()
    assert stream.stopped
    assert store.closed


def test_stream_bounded_queue_drops_and_ordered_shutdown() -> None:
    block_worker = threading.Event()
    worker_started = threading.Event()

    class BlockingStore(InMemoryOrderBookStore):
        def record_message(self, product_id, payload, *, received_at=None):
            worker_started.set()
            block_worker.wait(timeout=2.0)
            return super().record_message(product_id, payload, received_at=received_at)

    store = BlockingStore()
    stream = OrderBookStream(
        PrimeConfig("AK", "SK", "PP", "SVC"),
        store=store,
        max_queue_size=2,
        top_of_book_interval=0.0,
    )
    payload = json.loads(_msg("snapshot", [{"side": "bid", "px": "2000", "qty": "1"}]))

    assert stream.enqueue("ETH-USD", payload) is True
    assert worker_started.wait(timeout=2.0)
    # Worker is blocked on message 1; queue holds at most 2 more before dropping.
    assert stream.enqueue("ETH-USD", payload) is True
    assert stream.enqueue("ETH-USD", payload) is True
    assert stream.enqueue("ETH-USD", payload) is False
    assert stream.dropped_count == 1
    assert stream.queue_depth == 2

    block_worker.set()
    stream.stop()
    # Ordered shutdown drained all 3 accepted messages, flushed, and closed store.
    assert store.message_count == 3
    assert store.closed
    assert store.flush_count >= 2
    assert stream.snapshot(0.1, 10).status == "disconnected"

    # Idempotent stop and ignored late callbacks.
    stream.stop()
    assert stream.enqueue("ETH-USD", payload) is False
    stream.ingest("ETH-USD", payload)
    stream._set_status("ETH-USD", "error", "late error")
    assert store.message_count == 3
    assert stream.snapshot(0.1, 10).status == "disconnected"


def test_stream_periodic_top_of_book_and_credential_free_logging(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = PrimeConfig("AK_SECRET_VALUE", "SK_SECRET_VALUE", "PP_SECRET_VALUE", "SVC_SECRET_VALUE")
    store = InMemoryOrderBookStore()
    stream = OrderBookStream(
        cfg,
        store=store,
        top_of_book_interval=60.0,
        summary_log_interval=0.0,
    )
    payload = json.loads(
        _msg(
            "snapshot",
            [
                {"side": "bid", "px": "2000.00", "qty": "1"},
                {"side": "offer", "px": "2001.00", "qty": "1"},
            ],
        )
    )

    with caplog.at_level(logging.INFO, logger="orderbook"):
        stream._set_status("ETH-USD", "connecting", None)
        stream.ingest("ETH-USD", payload)
        stream.ingest("ETH-USD", payload)
        stream.stop()

    assert store.message_count == 2
    assert store.top_of_book_count == 1
    assert "status=connecting" in caplog.text
    assert "OrderBookStream summary" in caplog.text
    assert "messages=2" in caplog.text
    assert "drops=0" in caplog.text
    assert "queue_depth=" in caplog.text
    for secret in (cfg.access_key, cfg.secret_key, cfg.passphrase, cfg.svc_account_id):
        assert secret not in caplog.text
