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

import pytest

import cli
from orderbook import OrderBookStream
from prime_client import PrimeConfig


def test_parse_args_defaults_and_validation() -> None:
    args = cli.parse_args([])
    assert args.product == "ETH-USD"
    assert args.agg is None
    assert args.rows == 20
    assert args.once is False

    custom = cli.parse_args(["--product", "BTC-USD", "--agg", "1", "--rows", "10", "--once"])
    assert custom.product == "BTC-USD"
    assert custom.agg == 1.0
    assert custom.rows == 10
    assert custom.once is True

    with pytest.raises(SystemExit):
        cli.parse_args(["--rows", "0"])
    with pytest.raises(SystemExit):
        cli.parse_args(["--agg", "0"])


def test_render_book_with_snapshot_and_empty_state() -> None:
    stream = OrderBookStream(PrimeConfig("AK", "SK", "PP", "SVC"))
    empty_out = cli.render_book(stream.snapshot(0.1, 10), 0.1)
    assert "waiting for snapshot..." in empty_out

    stream.ingest(
        "ETH-USD",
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
        },
    )
    out = cli.render_book(stream.snapshot(0.1, 10), 0.1)
    stream.stop()
    assert "ETH-USD" in out
    assert "ASK" in out
    assert "BID" in out
    assert "mid 2,000.2" in out


def test_main_missing_credentials_returns_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(cli, "load_prime_config", lambda: None)
    assert cli.main([]) == 1
    assert "Missing credentials" in capsys.readouterr().err
