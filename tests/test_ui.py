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

from orderbook import OrderBookStream
from prime_client import PrimeConfig
from ui import (
    compute_display_precision,
    format_price,
    render_orderbook_table,
    run_snapshot_loop,
)


def _snapshot_payload() -> dict:
    return json.loads(
        json.dumps(
            {
                "channel": "l2_data",
                "events": [
                    {
                        "type": "snapshot",
                        "updates": [
                            {"side": "bid", "px": "2000.00", "qty": "1.5"},
                            {"side": "offer", "px": "2000.50", "qty": "2.0"},
                        ],
                    }
                ],
            }
        )
    )


def test_display_precision_format_and_table_rendering() -> None:
    assert compute_display_precision("0.01", 0.1) == (2, 1)
    assert compute_display_precision("0.0001", 0.001) == (4, 3)
    assert format_price(None, 2) == "—"
    assert format_price(Decimal("2500.5"), 2) == "2,500.50"

    stream = OrderBookStream(PrimeConfig("AK", "SK", "PP", "SVC"))
    stream.ingest("ETH-USD", _snapshot_payload())
    snap = stream.snapshot(0.1, 10)
    stream.stop()

    markup = render_orderbook_table(snap, top_dp=2, ladder_dp=1)
    assert "ASK" in markup
    assert "BID" in markup
    assert "Mid 2,000.25" in markup


def test_run_snapshot_loop_exits_cleanly_on_cleared_builtins() -> None:
    """Simulate marimo's kernel.teardown() clearing cell globals (including __builtins__)."""
    stream = OrderBookStream(PrimeConfig("AK", "SK", "PP", "SVC"))
    payload = _snapshot_payload()
    seen: list[int] = []
    uncaught: list[BaseException] = []

    cell_globals: dict[str, object] = {"__builtins__": __builtins__, "seen": seen}
    exec(
        "def cb(snap):\n"
        "    if snap.last_updated:\n"
        "        snap.last_updated.strftime('%H:%M:%S UTC')\n"
        "    seen.append(snap.version)\n",
        cell_globals,
    )
    cb = cell_globals["cb"]

    def runner() -> None:
        try:
            run_snapshot_loop(
                stream,
                start_version=0,
                product_id="ETH-USD",
                agg_level=0.1,
                row_count=10,
                top_dp=2,
                ladder_dp=1,
                on_snapshot=cb,  # type: ignore[arg-type]
                current_thread_fn=None,
                wait_timeout=0.05,
                interval=0.01,
            )
        except BaseException as exc:  # pragma: no cover - regression guard
            uncaught.append(exc)

    t = threading.Thread(target=runner, daemon=True)
    t.start()
    stream.ingest("ETH-USD", payload)
    deadline = time.monotonic() + 2.0
    while not seen and time.monotonic() < deadline:
        time.sleep(0.01)
    assert seen

    cell_globals.clear()
    stream.ingest("ETH-USD", payload)
    t.join(timeout=2.0)
    stream.stop()
    assert not t.is_alive()
    assert uncaught == []
