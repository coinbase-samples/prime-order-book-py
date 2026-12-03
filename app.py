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

import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium", app_title="Coinbase Prime Order Book")


@app.cell
def _():
    import atexit
    import html
    import time
    from decimal import Decimal

    import marimo as mo

    from orderbook import OrderBookStream, compute_agg_level_config
    from prime_client import DEFAULT_PRODUCT_ID, fetch_products, load_prime_config

    config = load_prime_config()
    products, products_error = fetch_products(config)
    stream = OrderBookStream(config)
    atexit.register(stream.stop)

    default_product = DEFAULT_PRODUCT_ID if DEFAULT_PRODUCT_ID in products else next(iter(products))
    product_select = mo.ui.dropdown(
        options=list(products),
        value=default_product,
        searchable=True,
        label="Product",
    )
    row_count_slider = mo.ui.slider(
        start=10,
        stop=100,
        step=1,
        value=50,
        show_value=True,
        label="Rows",
    )
    return (
        Decimal,
        compute_agg_level_config,
        html,
        mo,
        product_select,
        products,
        products_error,
        row_count_slider,
        stream,
        time,
    )


@app.cell
def _(compute_agg_level_config, mo, product_select, products, stream):
    product_id = product_select.value
    stream.set_product(product_id)

    tick = products.get(product_id)
    agg_cfg = compute_agg_level_config(product_id, tick)
    agg_level_slider = mo.ui.slider(
        start=agg_cfg.min_val,
        stop=agg_cfg.max_val,
        step=agg_cfg.step,
        value=agg_cfg.default,
        include_input=True,
        label="Agg level",
    )
    return agg_cfg, agg_level_slider, product_id, tick


@app.cell
def _(agg_level_slider, mo, product_select, products, products_error, row_count_slider):
    notice = (
        mo.callout(mo.md(f"**Fallback product list:** {products_error}"), kind="warn")
        if products_error
        else mo.md(f"Loaded **{len(products):,}** spot pairs from Coinbase Prime.")
    )
    mo.vstack(
        [
            mo.md("# Coinbase Prime L2 Order Book"),
            notice,
            mo.hstack(
                [product_select, agg_level_slider, row_count_slider],
                justify="start",
                align="end",
                gap=1.25,
                wrap=True,
            ),
        ],
        gap=0.75,
    )
    return


@app.cell
def _(
    Decimal,
    agg_cfg,
    agg_level_slider,
    html,
    mo,
    product_id,
    row_count_slider,
    stream,
    tick,
    time,
):
    raw_agg = agg_level_slider.value
    agg_level = float(raw_agg) if raw_agg and float(raw_agg) > 0 else agg_cfg.default
    row_count = int(row_count_slider.value)

    def decimals_for(step: float | str | Decimal) -> int:
        exp = Decimal(str(step)).normalize().as_tuple().exponent
        return max(0, -exp) if isinstance(exp, int) else 2

    top_dp = max(decimals_for(tick or agg_level), decimals_for(agg_level))
    ladder_dp = decimals_for(agg_level)

    def fmt_px(val: Decimal | float | None, dp: int) -> str:
        return "—" if val is None else f"{float(val):,.{dp}f}"

    def render_table(snap) -> str:
        asks = snap.df[snap.df["side"] == "ask"]
        bids = snap.df[snap.df["side"] == "bid"]
        s = snap.summary
        mid_row = (
            f"Mid {fmt_px(s.mid_price, top_dp)} · Spread {fmt_px(s.spread, top_dp)}"
            + (f" ({s.spread_bps:+.2f} bps)" if s.spread_bps is not None else "")
            if s.mid_price is not None
            else "Waiting for top-of-book data"
        )

        def tr(side_cls: str, label: str, row) -> str:
            px = html.escape(fmt_px(row["px"], ladder_dp))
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

    def build_view(snap):
        s = snap.summary
        updated = snap.last_updated.strftime("%H:%M:%S UTC") if snap.last_updated else "—"
        stats = mo.hstack(
            [
                mo.stat(
                    label=f"{product_id} Mid", value=fmt_px(s.mid_price, top_dp), bordered=True
                ),
                mo.stat(label="Best Bid", value=fmt_px(s.best_bid, top_dp), bordered=True),
                mo.stat(label="Best Ask", value=fmt_px(s.best_ask, top_dp), bordered=True),
                mo.stat(
                    label="Spread",
                    value=fmt_px(s.spread, top_dp),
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
            body = mo.callout(mo.md(f"**Stream error:** {snap.error}"), kind="danger")
        elif snap.df.empty:
            body = mo.callout(mo.md(f"Waiting for L2 snapshot for **{product_id}**…"), kind="info")
        else:
            body = mo.Html(render_table(snap))
        return mo.vstack([stats, status, body], gap=0.75)

    initial_snap = stream.snapshot(agg_level, row_count)
    mo.output.replace(build_view(initial_snap))

    def _push_updates(
        book_stream,
        start_version: int,
        agg: float,
        rows: int,
        render_view,
        marimo_mod,
        time_mod,
    ) -> None:
        thread = marimo_mod.current_thread()
        version = start_version
        while not thread.should_exit and not book_stream.stopped:
            next_version = book_stream.wait_for_update(version, timeout=0.25)
            if thread.should_exit or book_stream.stopped:
                break
            if next_version == version:
                continue
            version = next_version
            try:
                marimo_mod.output.replace(render_view(book_stream.snapshot(agg, rows)))
            except (NameError, RuntimeError):
                break
            time_mod.sleep(0.1)

    if mo.running_in_notebook():
        mo.Thread(
            target=_push_updates,
            args=(stream, initial_snap.version, agg_level, row_count, build_view, mo, time),
            daemon=True,
        ).start()
    return


if __name__ == "__main__":
    app.run()
