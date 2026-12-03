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
import threading
import time
from decimal import Decimal

import pytest

from orderbook import OrderBookProcessor, OrderBookStream, compute_agg_level_config
from prime_client import PrimeConfig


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


def test_dynamic_agg_level_scales_by_pair() -> None:
    btc = compute_agg_level_config("BTC-USD", "0.01")
    eth = compute_agg_level_config("ETH-USD", "0.01")
    doge = compute_agg_level_config("DOGE-USD", "0.0001")
    assert btc.max_val > eth.max_val > doge.max_val
    assert btc.min_val <= btc.default <= btc.max_val
    assert doge.min_val <= doge.default <= doge.max_val


def test_stream_ingests_and_wakes_waiter() -> None:
    stream = OrderBookStream(PrimeConfig("AK", "SK", "PP", "SVC"))
    v0 = stream.snapshot(0.1, 10).version
    payload = json.loads(_msg("snapshot", [{"side": "bid", "px": "2000", "qty": "1"}]))

    def push() -> None:
        time.sleep(0.05)
        stream.ingest("ETH-USD", payload)

    t = threading.Thread(target=push, daemon=True)
    t.start()
    v1 = stream.wait_for_update(v0, timeout=2.0)
    t.join(timeout=1.0)
    assert v1 > v0
    assert len(stream.snapshot(0.1, 10).df) == 1
