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

    import marimo as mo

    from orderbook import OrderBookStream, compute_agg_level_config
    from prime_client import DEFAULT_PRODUCT_ID, fetch_products, load_prime_config
    from ui import build_orderbook_view, compute_display_precision, run_snapshot_loop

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
        build_orderbook_view,
        compute_agg_level_config,
        compute_display_precision,
        mo,
        product_select,
        products,
        products_error,
        row_count_slider,
        run_snapshot_loop,
        stream,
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
    agg_cfg,
    agg_level_slider,
    build_orderbook_view,
    compute_display_precision,
    mo,
    product_id,
    row_count_slider,
    run_snapshot_loop,
    stream,
    tick,
):
    raw_agg = agg_level_slider.value
    agg_level = float(raw_agg) if raw_agg and float(raw_agg) > 0 else agg_cfg.default
    row_count = int(row_count_slider.value)
    top_dp, ladder_dp = compute_display_precision(tick, agg_level)

    initial_snap = stream.snapshot(agg_level, row_count)
    mo.output.replace(
        build_orderbook_view(
            initial_snap,
            product_id=product_id,
            agg_level=agg_level,
            top_dp=top_dp,
            ladder_dp=ladder_dp,
        )
    )

    if mo.running_in_notebook():
        mo.Thread(
            target=run_snapshot_loop,
            kwargs={
                "stream": stream,
                "start_version": initial_snap.version,
                "product_id": product_id,
                "agg_level": agg_level,
                "row_count": row_count,
                "top_dp": top_dp,
                "ladder_dp": ladder_dp,
            },
            daemon=True,
        ).start()
    return


if __name__ == "__main__":
    app.run()
