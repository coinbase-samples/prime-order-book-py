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

import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import logging
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import websockets
from dotenv import load_dotenv
from prime_sdk.client_services import PrimeServicesClient
from prime_sdk.credentials import Credentials
from prime_sdk.services.portfolios import ListPortfoliosRequest
from prime_sdk.services.products import ListProductsRequest
from prime_sdk.utils import PaginationParams

logger = logging.getLogger(__name__)

WS_URI = "wss://ws-feed.prime.coinbase.com"
L2_CHANNEL = "l2_data"
DEFAULT_PRODUCT_ID = "ETH-USD"
FALLBACK_PRODUCTS: dict[str, str | None] = {
    "BTC-USD": "0.01",
    "ETH-USD": "0.01",
    "SOL-USD": "0.01",
    "LTC-USD": "0.01",
    "DOGE-USD": "0.0001",
}


@dataclass(frozen=True)
class PrimeConfig:
    access_key: str
    secret_key: str
    passphrase: str
    svc_account_id: str

    def to_sdk_credentials(self) -> Credentials:
        return Credentials(
            access_key=self.access_key,
            passphrase=self.passphrase,
            signing_key=self.secret_key,
            svc_account_id=self.svc_account_id,
        )


def load_prime_config(*, dotenv_path: str | None = None) -> PrimeConfig | None:
    load_dotenv(dotenv_path=dotenv_path)
    access_key = os.getenv("API_KEY", "").strip()
    secret_key = os.getenv("SECRET_KEY", "").strip()
    passphrase = os.getenv("PASSPHRASE", "").strip()
    svc_account_id = os.getenv("SVC_ACCOUNTID", "").strip()
    if not (access_key and secret_key and passphrase and svc_account_id):
        return None
    return PrimeConfig(access_key, secret_key, passphrase, svc_account_id)


def fetch_products(
    config: PrimeConfig | None,
    *,
    services_client: PrimeServicesClient | None = None,
) -> tuple[dict[str, str | None], str | None]:
    """Return ``({product_id: price_increment}, error)`` via ``prime-sdk-py``."""
    if config is None and services_client is None:
        return dict(FALLBACK_PRODUCTS), "Missing .env credentials; using fallback pairs."

    try:
        client = services_client or PrimeServicesClient(config.to_sdk_credentials())
        portfolios = client.portfolios.list_portfolios(ListPortfoliosRequest()).portfolios or []
        if not portfolios or not portfolios[0].id:
            return dict(FALLBACK_PRODUCTS), "No Coinbase Prime portfolio found."

        portfolio_id = portfolios[0].id
        products: dict[str, str | None] = {}
        cursor = ""
        while True:
            resp = client.products.list_products(
                ListProductsRequest(
                    portfolio_id=portfolio_id,
                    product_type="SPOT",
                    pagination=PaginationParams(cursor=cursor, limit="3000"),
                )
            )
            for prod in resp.products or []:
                if prod.id:
                    products[prod.id] = prod.price_increment
            if not (resp.pagination and resp.pagination.has_next and resp.pagination.next_cursor):
                break
            cursor = resp.pagination.next_cursor

        if not products:
            return dict(FALLBACK_PRODUCTS), "Prime REST API returned no spot products."
        return dict(sorted(products.items())), None
    except Exception as exc:
        return dict(FALLBACK_PRODUCTS), f"Prime REST error: {exc}"


def sign_ws_message(
    channel: str,
    access_key: str,
    secret_key: str,
    svc_account_id: str,
    product_id: str,
    timestamp: str,
) -> str:
    msg = channel + access_key + svc_account_id + timestamp + product_id
    digest = hmac.new(secret_key.encode(), msg.encode(), digestmod=hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


def create_subscribe_message(
    config: PrimeConfig,
    product_id: str,
    *,
    timestamp: str | None = None,
) -> str:
    ts = timestamp if timestamp is not None else str(int(time.time()))
    sig = sign_ws_message(
        L2_CHANNEL,
        config.access_key,
        config.secret_key,
        config.svc_account_id,
        product_id,
        ts,
    )
    return json.dumps(
        {
            "type": "subscribe",
            "channel": L2_CHANNEL,
            "access_key": config.access_key,
            "api_key_id": config.svc_account_id,
            "timestamp": ts,
            "passphrase": config.passphrase,
            "signature": sig,
            "product_ids": [product_id],
        }
    )


class PrimeFeedClient:
    """Background WebSocket client for Coinbase Prime ``l2_data`` messages."""

    def __init__(
        self,
        config: PrimeConfig | None,
        *,
        on_message: Callable[[str, dict[str, Any]], None],
        on_status: Callable[[str, str, str | None], None],
        uri: str = WS_URI,
        open_timeout: float = 10.0,
    ) -> None:
        self._config = config
        self._on_message = on_message
        self._on_status = on_status
        self._uri = uri
        self._open_timeout = open_timeout

        self._lock = threading.Lock()
        self._product_id = DEFAULT_PRODUCT_ID
        self._stop_event = threading.Event()
        self._stopped = False
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._switch_event: asyncio.Event | None = None
        self._stream_task: asyncio.Task[None] | None = None
        self._active_ws: Any = None

    @property
    def stopped(self) -> bool:
        with self._lock:
            return self._stopped

    def set_product(self, product_id: str) -> None:
        if self._config is None:
            with self._lock:
                if self._stopped:
                    return
                self._product_id = product_id
            self._emit_status(product_id, "error", "Missing .env credentials.")
            return

        with self._lock:
            if self._stopped:
                return
            if product_id == self._product_id and self._thread and self._thread.is_alive():
                return
            self._product_id = product_id
            loop, switch_event = self._loop, self._switch_event
            need_start = self._thread is None or not self._thread.is_alive()
            if need_start:
                self._stop_event.clear()
                self._thread = threading.Thread(target=self._run, daemon=True)
                self._thread.start()

        self._emit_status(product_id, "connecting", None)
        if not need_start and loop is not None:
            self._schedule_on_loop(loop, self._resubscribe, switch_event)

    def stop(self, *, timeout: float = 2.0) -> None:
        with self._lock:
            if self._stopped:
                return
            self._stopped = True
            self._stop_event.set()
            product_id = self._product_id
            loop = self._loop
            switch_event = self._switch_event
            thread = self._thread

        if loop is not None:
            self._schedule_on_loop(loop, self._shutdown_loop, switch_event)
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        self._emit_status(product_id, "disconnected", None, allow_after_stop=True)

    @staticmethod
    def _schedule_on_loop(
        loop: asyncio.AbstractEventLoop,
        callback: Callable[..., None],
        *args: Any,
    ) -> None:
        with contextlib.suppress(RuntimeError):
            if not loop.is_closed():
                loop.call_soon_threadsafe(callback, *args)

    def _resubscribe(self, switch_event: asyncio.Event | None) -> None:
        if switch_event is not None:
            switch_event.set()
        if self._active_ws is not None:
            asyncio.create_task(self._close_ws(self._active_ws))

    def _shutdown_loop(self, switch_event: asyncio.Event | None) -> None:
        if switch_event is not None:
            switch_event.set()
        if self._active_ws is not None:
            asyncio.create_task(self._close_ws(self._active_ws))
        with self._lock:
            task = self._stream_task
        if task is not None and not task.done():
            task.cancel()

    @staticmethod
    async def _close_ws(ws: Any) -> None:
        with contextlib.suppress(Exception):
            await ws.close()

    def _emit_status(
        self,
        product_id: str,
        status: str,
        error: str | None,
        *,
        allow_after_stop: bool = False,
    ) -> None:
        if not allow_after_stop and self._stop_event.is_set():
            return
        self._on_status(product_id, status, error)

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        switch_event = asyncio.Event()
        with self._lock:
            if self._stop_event.is_set():
                loop.close()
                return
            self._loop = loop
            self._switch_event = switch_event
            task = loop.create_task(self._stream_loop(switch_event))
            self._stream_task = task
        try:
            with contextlib.suppress(asyncio.CancelledError):
                loop.run_until_complete(task)
        finally:
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
            for t in pending:
                t.cancel()
            if pending:
                with contextlib.suppress(Exception):
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            with self._lock:
                self._loop = None
                self._switch_event = None
                self._stream_task = None
                self._active_ws = None
            loop.close()

    async def _stream_loop(self, switch_event: asyncio.Event) -> None:
        assert self._config is not None
        backoff = 1.0
        while not self._stop_event.is_set():
            switch_event.clear()
            with self._lock:
                product_id = self._product_id
            self._emit_status(product_id, "connecting", None)
            try:
                async with websockets.connect(
                    self._uri,
                    open_timeout=self._open_timeout,
                    ping_interval=20,
                    ping_timeout=20,
                    max_size=None,
                ) as ws:
                    if self._stop_event.is_set():
                        break
                    self._active_ws = ws
                    await ws.send(create_subscribe_message(self._config, product_id))
                    backoff = 1.0
                    async for raw in ws:
                        if self._stop_event.is_set() or switch_event.is_set():
                            break
                        text = raw.decode() if isinstance(raw, bytes) else raw
                        self._dispatch(text, product_id)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                if not self._stop_event.is_set() and not switch_event.is_set():
                    self._emit_status(product_id, "error", str(exc))
            finally:
                self._active_ws = None

            if self._stop_event.is_set() or switch_event.is_set():
                continue
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(switch_event.wait(), timeout=backoff)
            backoff = min(backoff * 2.0, 15.0)

    def _dispatch(self, raw: str, product_id: str) -> None:
        if self._stop_event.is_set():
            return
        try:
            parsed = json.loads(raw)
        except (json.JSONDecodeError, TypeError, ValueError):
            logger.warning("Ignoring malformed WebSocket payload for %s", product_id)
            return
        if not isinstance(parsed, dict):
            return
        if parsed.get("type") == "error":
            self._emit_status(product_id, "error", parsed.get("message") or str(parsed))
            return
        if (
            parsed.get("channel") == L2_CHANNEL
            and parsed.get("events")
            and not self._stop_event.is_set()
        ):
            self._on_message(product_id, parsed)
