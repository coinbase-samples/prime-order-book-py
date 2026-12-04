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

"""Terminal example of the Prime L2 book, without the marimo UI.

uv run python cli.py
uv run python cli.py --product BTC-USD --agg 1 --rows 20
uv run python cli.py --once
"""

from __future__ import annotations

import argparse
import sys
import time
from decimal import Decimal

from orderbook import OrderBookSnapshot, OrderBookStream, compute_agg_level_config
from prime_client import DEFAULT_PRODUCT_ID, load_prime_config

_CLEAR = "\033[H\033[2J"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Print a live Coinbase Prime L2 order book.")
    parser.add_argument("--product", default=DEFAULT_PRODUCT_ID, help="Spot product id")
    parser.add_argument(
        "--agg",
        type=float,
        default=None,
        help="Price bucket size. Defaults from the product.",
    )
    parser.add_argument("--rows", type=int, default=20, help="Ladder rows to print")
    parser.add_argument("--once", action="store_true", help="Print one snapshot and exit")
    args = parser.parse_args(argv)
    if args.rows < 1:
        parser.error("--rows must be at least 1")
    if args.agg is not None and args.agg <= 0:
        parser.error("--agg must be positive")
    return args


def decimals_for(step: float | str | Decimal) -> int:
    exp = Decimal(str(step)).normalize().as_tuple().exponent
    return max(0, -exp) if isinstance(exp, int) else 2


def render_book(snap: OrderBookSnapshot, agg_level: float) -> str:
    summary = snap.summary
    dp = decimals_for(agg_level)

    def px(val: Decimal | None) -> str:
        return "—" if val is None else f"{float(val):,.{dp}f}"

    header = (
        f"{snap.product_id}  status={snap.status}  updates={snap.update_count:,}  agg={agg_level:g}"
    )
    if snap.last_updated is not None:
        header += f"  updated={snap.last_updated.strftime('%H:%M:%S')}Z"

    spread = f"spread {px(summary.spread)}"
    if summary.spread_bps is not None:
        spread += f" ({summary.spread_bps:.2f} bps)"

    lines = [
        header,
        f"bid {px(summary.best_bid)}  ask {px(summary.best_ask)}  "
        f"mid {px(summary.mid_price)}  {spread}",
        "",
        f"{'Side':<6}{'Price':>16}{'Qty':>16}{'Cumulative':>16}",
    ]
    if snap.error:
        lines.append(f"error: {snap.error}")
    if snap.df.empty:
        lines.append("waiting for snapshot...")
    else:
        for row in snap.df.itertuples(index=False):
            lines.append(
                f"{row.side.upper():<6}{row.px:>16,.{dp}f}{row.qty:>16,.4f}{row.total:>16,.4f}"
            )
    return "\n".join(lines) + "\n"


def paint(text: str) -> None:
    if sys.stdout.isatty():
        sys.stdout.write(_CLEAR)
    sys.stdout.write(text)
    sys.stdout.flush()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    config = load_prime_config()
    if config is None:
        print(
            "Missing credentials. Copy example.env to .env and set "
            "API_KEY, PASSPHRASE, SECRET_KEY, and SVC_ACCOUNTID.",
            file=sys.stderr,
        )
        return 1

    agg_level = args.agg if args.agg is not None else compute_agg_level_config(args.product).default
    stream = OrderBookStream(config)
    stream.set_product(args.product)
    seen = 0
    deadline = time.monotonic() + 30
    try:
        while not stream.stopped:
            version = stream.wait_for_update(seen, timeout=0.5)
            if version == seen:
                if args.once and time.monotonic() > deadline:
                    print("Timed out waiting for L2 data.", file=sys.stderr)
                    return 1
                continue
            seen = version
            snap = stream.snapshot(agg_level, args.rows)
            paint(render_book(snap, agg_level))
            if args.once and (not snap.df.empty or snap.error):
                return 1 if snap.error and snap.df.empty else 0
            if args.once and time.monotonic() > deadline:
                print("Timed out waiting for L2 data.", file=sys.stderr)
                return 1
    except KeyboardInterrupt:
        return 0
    finally:
        stream.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
