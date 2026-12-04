# Coinbase Prime Order Book

Real-time L2 order book viewer for Coinbase Prime built with [marimo](https://marimo.io/) and [`prime-sdk-py`](https://github.com/coinbase/prime-sdk-py).

## Structure

- `prime_client.py`: Coinbase Prime credential loading, REST spot product discovery (`prime-sdk-py`), WebSocket HMAC signing, and the `l2_data` feed client (`PrimeFeedClient`).
- `orderbook.py`: In-memory L2 order book ingestion (`OrderBookStream` with bounded non-blocking queue and drop counting), book maintenance (`OrderBookProcessor`), and price-bucket aggregation.
- `storage.py`: Swappable `OrderBookStore` protocol and thread-safe bounded `InMemoryOrderBookStore` for raw L2 messages and top-of-book snapshots preserving `Decimal` precision.
- `ui.py`: Display formatting, HTML ladder rendering, marimo view composition, and the live snapshot push loop (`run_snapshot_loop`).
- `app.py`: Thin marimo notebook wiring controls, the order book stream, and `ui.py`.
- `cli.py`: Minimal terminal client to stream the live order book without marimo.

## Requirements

- Python 3.12+
- [uv](https://docs.astral.sh/uv/)
- Coinbase Prime API credentials (`API_KEY`, `PASSPHRASE`, `SECRET_KEY`, `SVC_ACCOUNTID`)

## Setup

1. Clone the repository and sync dependencies:

```bash
git clone https://github.com/coinbase-samples/prime-order-book-py
cd prime-order-book-py
uv sync
```

2. Copy `example.env` to `.env` and fill in your credentials:

```bash
cp example.env .env
```

## Run

### Marimo web UI

```bash
uv run marimo run app.py
```

Or open in notebook edit mode:

```bash
uv run marimo edit app.py
```

Controls:

- **Product**: Searchable dropdown of spot pairs loaded from the Coinbase Prime REST API.
- **Agg level**: Price bucket slider with manual numeric input, scaled per product.
- **Rows**: Ladder row count (`10` to `100`).

### Terminal CLI (without marimo)

```bash
uv run python cli.py
uv run python cli.py --product BTC-USD --agg 1 --rows 20
uv run python cli.py --once
```

## Development

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest
uv run marimo check app.py
```

## License

Apache License 2.0. See `LICENSE` and `THIRD-PARTY-NOTICES`.
