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

import html
import time
from collections.abc import Callable
from decimal import Decimal
from typing import Any

import marimo as mo

from orderbook import OrderBookSnapshot, OrderBookStream


def decimals_for(step: float | str | Decimal) -> int:
    exp = Decimal(str(step)).normalize().as_tuple().exponent
    return max(0, -exp) if isinstance(exp, int) else 2


def compute_display_precision(
    tick: str | float | Decimal | None,
    agg_level: float | str | Decimal,
) -> tuple[int, int]:
    """Return ``(top_of_book_decimals, ladder_decimals)`` for display formatting."""
    ladder_dp = decimals_for(agg_level)
    top_dp = max(decimals_for(tick or agg_level), ladder_dp)
    return top_dp, ladder_dp


def format_price(val: Decimal | float | None, decimals: int) -> str:
    return "—" if val is None else f"{float(val):,.{decimals}f}"


def render_orderbook_table(snap: OrderBookSnapshot, *, top_dp: int, ladder_dp: int) -> str:
    asks = snap.df[snap.df["side"] == "ask"]
    bids = snap.df[snap.df["side"] == "bid"]
    s = snap.summary
    mid_row = (
        f"Mid {format_price(s.mid_price, top_dp)} · Spread {format_price(s.spread, top_dp)}"
        + (f" ({s.spread_bps:+.2f} bps)" if s.spread_bps is not None else "")
        if s.mid_price is not None
        else "Waiting for top-of-book data"
    )

    def tr(side_cls: str, label: str, row: Any) -> str:
        px = html.escape(format_price(row["px"], ladder_dp))
        qty = f"{row['qty']:,.4f}"
        tot = f"{row['total']:,.4f}"
        return (
            f"<tr><td class='{side_cls}-px'>{label}</td>"
            f"<td class='num {side_cls}-px'>{px}</td>"
            f"<td class='num {side_cls}-qty'>{qty}</td>"
            f"<td class='num {side_cls}-qty'>{tot}</td></tr>"
        )

    rows = (
        [tr("ask", "ASK", r) for _, r in asks.iterrows()]
        + [f"<tr class='mid'><td colspan='4'>{html.escape(mid_row)}</td></tr>"]
        + [tr("bid", "BID", r) for _, r in bids.iterrows()]
    )
    return f"""
    <style>
      .ob {{ max-width: 640px; border-collapse: collapse; width: 100%;
             font: 13px ui-monospace, SFMono-Regular, Menlo, monospace;
             font-variant-numeric: tabular-nums; border: 1px solid #d0d7de; }}
      .ob th {{ background: #1f2937; color: #f9fafb; padding: 7px 10px; text-align: right; }}
      .ob th:first-child {{ text-align: left; width: 56px; }}
      .ob td {{ padding: 4px 10px; border-bottom: 1px solid rgba(0,0,0,.08); }}
      .ob .num {{ text-align: right; }}
      .ob .ask-px {{ background: #dc143c; color: #fff; font-weight: 700; }}
      .ob .ask-qty {{ background: #faa0a0; color: #1f1f1f; }}
      .ob .bid-px {{ background: #50c878; color: #0b2e13; font-weight: 700; }}
      .ob .bid-qty {{ background: #c1e1c1; color: #1f1f1f; }}
      .ob .mid td {{ text-align: center; background: #f3f4f6; color: #111; font-weight: 600; }}
    </style>
    <table class="ob">
      <thead><tr><th>Side</th><th>Price</th><th>Qty</th><th>Cumulative</th></tr></thead>
      <tbody>{"".join(rows)}</tbody>
    </table>
    """


def build_orderbook_view(
    snap: OrderBookSnapshot,
    *,
    product_id: str,
    agg_level: float,
    top_dp: int,
    ladder_dp: int,
) -> Any:
    s = snap.summary
    updated = snap.last_updated.strftime("%H:%M:%S UTC") if snap.last_updated else "—"
    stats = mo.hstack(
        [
            mo.stat(
                label=f"{product_id} Mid",
                value=format_price(s.mid_price, top_dp),
                bordered=True,
            ),
            mo.stat(label="Best Bid", value=format_price(s.best_bid, top_dp), bordered=True),
            mo.stat(label="Best Ask", value=format_price(s.best_ask, top_dp), bordered=True),
            mo.stat(
                label="Spread",
                value=format_price(s.spread, top_dp),
                caption=f"{s.spread_bps:+.2f} bps" if s.spread_bps is not None else "—",
                bordered=True,
            ),
        ],
        widths="equal",
        gap=0.75,
    )
    status = mo.md(
        f"**Status:** `{snap.status}` · **Updated:** `{updated}` · "
        f"**Updates:** `{snap.update_count:,}` · **Agg:** `{agg_level:g}`"
    )
    if snap.error:
        body: Any = mo.callout(mo.md(f"**Stream error:** {snap.error}"), kind="danger")
    elif snap.df.empty:
        body = mo.callout(mo.md(f"Waiting for L2 snapshot for **{product_id}**…"), kind="info")
    else:
        body = mo.Html(render_orderbook_table(snap, top_dp=top_dp, ladder_dp=ladder_dp))
    return mo.vstack([stats, status, body], gap=0.75)


def run_snapshot_loop(
    stream: OrderBookStream,
    *,
    start_version: int,
    product_id: str,
    agg_level: float,
    row_count: int,
    top_dp: int,
    ladder_dp: int,
    on_snapshot: Callable[[OrderBookSnapshot], None] | None = None,
    current_thread_fn: Callable[[], Any] | None = mo.current_thread,
    wait_timeout: float = 0.25,
    interval: float = 0.1,
) -> None:
    """Push coalesced snapshots to marimo until stopped or kernel teardown."""
    thread = current_thread_fn() if current_thread_fn is not None else None
    version = start_version
    while not stream.stopped and not getattr(thread, "should_exit", False):
        next_version = stream.wait_for_update(version, timeout=wait_timeout)
        if stream.stopped or getattr(thread, "should_exit", False):
            break
        if next_version == version:
            continue
        version = next_version
        try:
            snap = stream.snapshot(agg_level, row_count)
            if on_snapshot is not None:
                on_snapshot(snap)
            else:
                mo.output.replace(
                    build_orderbook_view(
                        snap,
                        product_id=product_id,
                        agg_level=agg_level,
                        top_dp=top_dp,
                        ladder_dp=ladder_dp,
                    )
                )
        except (KeyError, NameError, RuntimeError):
            break
        if interval > 0:
            time.sleep(interval)
