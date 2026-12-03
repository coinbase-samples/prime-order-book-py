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

import base64
import hashlib
import hmac
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from prime_client import (
    PrimeConfig,
    PrimeFeedClient,
    create_subscribe_message,
    fetch_products,
    load_prime_config,
)


def test_load_prime_config(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("API_KEY", "SECRET_KEY", "PASSPHRASE", "SVC_ACCOUNTID"):
        monkeypatch.delenv(key, raising=False)
    assert load_prime_config(dotenv_path="/nonexistent/.env") is None

    monkeypatch.setenv("API_KEY", "ak")
    monkeypatch.setenv("SECRET_KEY", "sk")
    monkeypatch.setenv("PASSPHRASE", "pp")
    monkeypatch.setenv("SVC_ACCOUNTID", "svc")
    assert load_prime_config(dotenv_path="/nonexistent/.env") == PrimeConfig(
        "ak", "sk", "pp", "svc"
    )


def test_fetch_products_via_sdk_and_fallback() -> None:
    mock_client = MagicMock()
    mock_client.portfolios.list_portfolios.return_value = SimpleNamespace(
        portfolios=[SimpleNamespace(id="port-1")]
    )
    mock_client.products.list_products.return_value = SimpleNamespace(
        products=[
            SimpleNamespace(id="SOL-USD", price_increment="0.01"),
            SimpleNamespace(id="BTC-USD", price_increment="0.01"),
        ],
        pagination=SimpleNamespace(has_next=False, next_cursor=""),
    )

    products, err = fetch_products(
        PrimeConfig("ak", "sk", "pp", "svc"), services_client=mock_client
    )
    assert err is None
    assert list(products) == ["BTC-USD", "SOL-USD"]

    fallback, err = fetch_products(None)
    assert err is not None
    assert "ETH-USD" in fallback


def test_subscribe_signing() -> None:
    cfg = PrimeConfig("AK", "SK", "PP", "SVC")
    payload = json.loads(create_subscribe_message(cfg, "ETH-USD", timestamp="1700000000"))
    expected = base64.b64encode(
        hmac.new(b"SK", b"l2_dataAKSVC1700000000ETH-USD", hashlib.sha256).digest()
    ).decode()
    assert payload["signature"] == expected
    assert payload["product_ids"] == ["ETH-USD"]


def test_feed_client_dispatches_l2_and_errors() -> None:
    messages: list[tuple[str, dict]] = []
    statuses: list[tuple[str, str, str | None]] = []
    client = PrimeFeedClient(
        PrimeConfig("AK", "SK", "PP", "SVC"),
        on_message=lambda pid, msg: messages.append((pid, msg)),
        on_status=lambda pid, st, err: statuses.append((pid, st, err)),
    )

    l2_msg = json.dumps(
        {
            "channel": "l2_data",
            "events": [
                {"type": "snapshot", "updates": [{"side": "bid", "px": "2000", "qty": "1"}]}
            ],
        }
    )
    client._dispatch(l2_msg, "ETH-USD")
    assert len(messages) == 1
    assert messages[0][0] == "ETH-USD"

    client._dispatch(json.dumps({"type": "error", "message": "bad auth"}), "ETH-USD")
    assert statuses[-1] == ("ETH-USD", "error", "bad auth")
