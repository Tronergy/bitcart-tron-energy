"""
Runs inside Bitcart's own test setup, see tests/run.sh: real API, database, Redis
and payout code. The coin daemon and the rental service are local HTTP servers.
"""

import asyncio
import json
import os
import socket
import threading
import time
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from httpx import AsyncClient

from api.plugins import PluginContext, load_module
from api.redis import Redis
from api.services.payout_manager import PayoutManager
from api.services.plugin_registry import PluginRegistry
from api.settings import Settings
from tests.helper import create_store, create_token, create_user

pytestmark = pytest.mark.anyio

USDT = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
WALLET = "TJRabPrwbZy45sbavfcjinPJC18kjpRTv8"
CUSTOMER = "TNXoiAJ3dct8Fjg4M9fkLFh9S2v9TXc32G"
KEY = "omk_secret-key"
PRIVATE_KEY = "11" * 32
ESTIMATE = "/chain_relayers/portal/estimate"
EXECUTE = "/chain_relayers/portal/execute"
OPERATION = "/chain_relayers/portal/operations/"


class LocalServer:
    def __init__(self) -> None:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def handle_request(self) -> None:
                size = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(size)) if size else None
                answer = owner.handle(self.path, body, self.headers)
                if answer is None:
                    return
                status, content = answer
                data = json.dumps(content).encode()
                self.send_response(status)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = handle_request

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def handle(self, path: str, body: Any, headers: Any) -> tuple[int, Any] | None:
        raise NotImplementedError

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class Daemon(LocalServer):
    """Bitcart's TRX daemon with one wallet. Fees as in daemons/trx.py."""

    def __init__(self) -> None:
        super().__init__()
        self.reset()

    def reset(self) -> None:
        self.energy = 0
        self.energy_used = 64_285
        self.hangs_on: str | None = None
        self.broadcast_seconds = 0.0
        self.sent: list[Any] = []
        self.calls: list[str] = []

    def handle(self, path: str, body: Any, headers: Any) -> tuple[int, Any] | None:
        if path == "/spec":
            return 200, {"version": "1", "exceptions": {}}
        method = body["method"]
        self.calls.append(method)
        if method == self.hangs_on:
            time.sleep(3)
        params = body["params"]
        args = params if isinstance(params, list) else []
        return 200, {"jsonrpc": "2.0", "id": body["id"], "result": self.call(method, args)}

    def call(self, method: str, args: list[Any]) -> Any:
        if method == "readcontract":
            return {"decimals": 6, "symbol": "USDT", "balanceOf": 500_000_000}[args[1]]
        if method == "normalizeaddress":
            return args[0]
        if method == "get_tokens":
            return {}
        if method == "transfer":
            return json.dumps({"to": args[1], "value": args[2]})
        if method == "payto":
            return json.dumps({"to": args[0], "value": args[1]})
        if method == "get_default_gas":
            return self.energy_used
        if method == "get_default_fee":
            return str(Decimal(max(self.energy_used - self.energy, 0)) / 10_000 + Decimal("0.345"))
        if method == "broadcast":
            time.sleep(self.broadcast_seconds)
            self.sent.append(json.loads(args[0]))
            self.energy = max(self.energy - self.energy_used, 0)
            return f"txid{len(self.sent)}"
        return {"get_tx_size": 345, "getaddress": WALLET, "signtransaction": args[0] if args else None}.get(method, True)


class RentalServer(LocalServer):
    """Delivers an order once per idempotency key."""

    def __init__(self, daemon: Daemon) -> None:
        super().__init__()
        self.daemon = daemon
        self.reset()

    def reset(self) -> None:
        self.requests: list[tuple[str, Any, str | None]] = []
        self.orders: dict[str, Any] = {}
        self.quote: dict[str, Any] = {"estimatedCostNative": "1.45", "unit": "TRX", "quoteId": "quote"}
        self.first_status = "pending"
        self.final_status = "completed"
        self.delivers = True
        self.delay = 0.0
        # path prefix -> answers to give before the normal one: an HTTP status,
        # "hang", "garbage" or "lost" (order accepted, answer cut off)
        self.faults: dict[str, list[Any]] = {}

    def handle(self, path: str, body: Any, headers: Any) -> tuple[int, Any] | None:
        self.requests.append((path, body, headers.get("x-api-key")))
        fault = next((faults.pop(0) for prefix, faults in self.faults.items() if path.startswith(prefix) and faults), None)
        if fault == "hang":
            time.sleep(0.6)
            return None
        if fault == "garbage":
            return 200, ["not", "an", "object"]
        if isinstance(fault, int):
            return fault, {"ok": False, "error": KEY}
        answer = self.answer(path, body)
        return None if fault == "lost" else (200, answer)

    def answer(self, path: str, body: Any) -> dict[str, Any]:
        if path == ESTIMATE:
            time.sleep(self.delay)
            return {"ok": True, **self.quote}
        if path == EXECUTE:
            key = body["idempotencyKey"]
            if key not in self.orders:
                self.orders[key] = body
                if self.delivers:
                    self.daemon.energy += body["payload"]["energy_amount"]
            return {"ok": True, "operationId": key, "status": self.first_status}
        return {"ok": True, "operation": {"status": self.final_status}}


@pytest.fixture(scope="session")
def renderer_socket() -> str:
    return "/nonexistent"


@pytest.fixture(scope="session")
def trx_daemon() -> Iterator[Daemon]:
    server = Daemon()
    yield server
    server.close()


@pytest.fixture(scope="session")
def rental_server(trx_daemon: Daemon) -> Iterator[RentalServer]:
    server = RentalServer(trx_daemon)
    yield server
    server.close()


@pytest.fixture(scope="session")
def settings(tmp_path_factory: pytest.TempPathFactory, trx_daemon: Daemon) -> Settings:
    os.environ.update(
        BITCART_ENV="testing",
        BITCART_CRYPTOS="trx",
        TRX_HOST="127.0.0.1",
        TRX_PORT=str(trx_daemon.port),
        BITCART_DATADIR=str(tmp_path_factory.mktemp("data")),
    )
    return Settings()


@pytest.fixture
def daemon(trx_daemon: Daemon) -> Daemon:
    trx_daemon.reset()
    return trx_daemon


@pytest.fixture
def rental(daemon: Daemon, rental_server: RentalServer) -> RentalServer:
    rental_server.reset()
    return rental_server


class Shop:
    def __init__(self, client: AsyncClient, token: str, store: dict[str, Any], redis: Redis, plugin: Any) -> None:
        self.client = client
        self.headers = {"Authorization": f"Bearer {token}"}
        self.store = store
        self.redis = redis
        self.plugin = plugin

    async def configure(self, **settings: Any) -> int:
        response = await self.client.post("/plugins/settings/tron_energy", json=settings, headers=self.headers)
        return response.status_code

    async def payout(self, **attrs: Any) -> str:
        data = {
            "amount": "25",
            "currency": "USDT",
            "destination": CUSTOMER,
            "store_id": self.store["id"],
            "wallet_id": self.store["wallets"][0],
            **attrs,
        }
        response = await self.client.post("/payouts", json=data, headers=self.headers)
        assert response.status_code == 200, response.text
        return str(response.json()["id"])

    async def command(self, command: str, *ids: str, **options: Any) -> None:
        data = {"ids": list(ids), "command": command, "options": options}
        response = await self.client.post("/payouts/batch", json=data, headers=self.headers)
        assert response.status_code == 200, response.text

    async def send(self, *ids: str, **options: Any) -> None:
        await self.command("send", *ids, **options)

    async def status(self, payout_id: str) -> str:
        response = await self.client.get(f"/payouts/{payout_id}", headers=self.headers)
        return str(response.json()["status"])


@pytest.fixture
async def shop(
    app: FastAPI, client: AsyncClient, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Shop]:
    module = load_module("modules/tronergy/tron_energy/plugin.py")
    monkeypatch.setattr(module.rental, "POLL_INTERVAL", 0.05)
    monkeypatch.setattr(module.rental, "REQUEST_TIMEOUT", 0.4)
    monkeypatch.setattr(module, "SHORT_TIMEOUT", 0.5)
    # The setting is in whole seconds and starts at 10, too long for a test
    monkeypatch.setattr(module.EnergySettings.model_fields["timeout_seconds"], "metadata", [])
    module.EnergySettings.model_rebuild(force=True)
    container = app.state.dishka_container
    redis = await container.get(Redis)
    await redis.delete(module.PAUSE_KEY)
    registry = await container.get(PluginRegistry)
    plugin = module.Plugin("modules/tronergy/tron_energy")
    plugin._set_context(PluginContext(registry, container))
    await plugin.startup()
    user = await create_user(client)
    token = (await create_token(client, user))["access_token"]
    store = await create_store(client, token, None, {"currency": "trx", "xpub": PRIVATE_KEY, "contract": USDT})
    shop = Shop(client, token, store, redis, plugin)
    url = f"http://127.0.0.1:{rental.port}"
    assert await shop.configure(enabled=True, api_key=KEY, api_url=url, timeout_seconds=2) == 200
    yield shop
    await redis.delete(module.PAUSE_KEY)


async def test_payout_with_rented_energy(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    payout = await shop.payout()
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert [tx["to"] for tx in daemon.sent] == [CUSTOMER]
    (order,) = rental.orders.values()
    assert order["payload"] == {"target_address": WALLET, "energy_amount": 64_285, "duration_seconds": 3600}
    assert order["quoteId"] == "quote"
    assert {key for _, _, key in rental.requests} == {KEY}


async def test_private_key_from_the_request_is_not_sent_to_the_rental_service(shop: Shop, rental: RentalServer) -> None:
    payout = await shop.payout()
    await shop.send(payout, wallets={shop.store["wallets"][0]: "22" * 32})
    assert len(rental.orders) == 1
    assert "22" * 32 not in str(rental.requests)
    assert PRIVATE_KEY not in str(rental.requests)


@pytest.mark.parametrize("setting", [{"enabled": False}, {"api_key": ""}])
async def test_plugin_that_is_off_does_nothing(
    shop: Shop, daemon: Daemon, rental: RentalServer, setting: dict[str, Any]
) -> None:
    await shop.configure(**setting)
    payout = await shop.payout()
    daemon.calls.clear()
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert rental.requests == []
    assert daemon.calls.count("transfer") == 1


async def test_plugin_is_off_by_default(shop: Shop) -> None:
    settings = type(await shop.plugin.get_plugin_settings())()
    assert settings.enabled is False
    assert settings.api_key == ""
    assert settings.api_url == "https://apiv2.tronergy.io/api"


async def test_admin_panel_has_a_title_for_each_setting(shop: Shop) -> None:
    root = Path(__file__).resolve().parent.parent
    fields = json.loads((root / "src/admin/tron_energy/config/fields.json").read_text())
    settings = await shop.plugin.get_plugin_settings()
    assert fields.keys() == type(settings).model_fields.keys()
    assert all(field["title"] for field in fields.values())


async def test_settings_are_saved_one_by_one_as_the_admin_panel_does(shop: Shop) -> None:
    await shop.configure(timeout_seconds="45")
    await shop.configure(enabled=False)
    settings = await shop.plugin.get_plugin_settings()
    assert (settings.timeout_seconds, settings.enabled, settings.api_key) == (45, False, KEY)


@pytest.mark.parametrize("url", ["http://example.com", "ftp://example.com", "http://127.0.0.1.example.com"])
async def test_key_is_not_sent_without_https(shop: Shop, url: str) -> None:
    settings_class = type(await shop.plugin.get_plugin_settings())
    with pytest.raises(ValueError, match="only sent over https"):
        settings_class(api_url=url)


@pytest.mark.parametrize("path", [ESTIMATE, EXECUTE, OPERATION])
@pytest.mark.parametrize("fault", [302, 401, 404, 500, "hang", "lost", "garbage"])
async def test_payout_is_sent_exactly_once_whatever_the_service_does(
    shop: Shop, daemon: Daemon, rental: RentalServer, path: str, fault: Any
) -> None:
    rental.faults[path] = [fault] * 1000
    payout = await shop.payout()
    started = time.monotonic()
    await shop.send(payout)
    assert time.monotonic() - started < 6
    assert await shop.status(payout) == "sent"
    assert len(daemon.sent) == 1
    assert len(rental.orders) <= 1


@pytest.mark.parametrize("fault", [429, 500, "hang", "lost", "garbage"])
async def test_unclear_answer_is_repeated_with_the_same_key(
    shop: Shop, daemon: Daemon, rental: RentalServer, fault: Any
) -> None:
    rental.faults[EXECUTE] = [fault]
    await shop.send(await shop.payout())
    keys = [body["idempotencyKey"] for path, body, _ in rental.requests if path == EXECUTE]
    assert len(keys) == 2
    assert len(set(keys)) == 1
    assert len(rental.orders) == 1
    assert len(daemon.sent) == 1


async def test_unreachable_service(shop: Shop, daemon: Daemon) -> None:
    await shop.configure(api_url="http://127.0.0.1:1")
    payout = await shop.payout()
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert len(daemon.sent) == 1


async def test_answer_that_trickles_in_does_not_hold_the_payout(shop: Shop, daemon: Daemon) -> None:
    server = socket.create_server(("127.0.0.1", 0))

    def trickle(connection: socket.socket) -> None:
        try:
            connection.recv(65_536)
            connection.sendall(b"HTTP/1.1 200 OK\r\ncontent-length: 9999\r\n\r\n")
            for _ in range(200):
                time.sleep(0.1)
                connection.sendall(b" ")
        except OSError:
            pass

    def serve() -> None:
        while True:
            try:
                connection, _ = server.accept()
            except OSError:
                return
            threading.Thread(target=trickle, args=(connection,), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()
    await shop.configure(api_url=f"http://127.0.0.1:{server.getsockname()[1]}")
    payout = await shop.payout()
    started = time.monotonic()
    await shop.send(payout)
    assert time.monotonic() - started < 6
    assert len(daemon.sent) == 1
    server.close()


@pytest.mark.parametrize(
    "quote",
    [
        {"quoteId": None},
        {"unit": "USD"},
        {"estimatedCostNative": "6.5"},
        {"estimatedCostNative": "1.45" + "0" * 100_000},
        *({"estimatedCostNative": price} for price in ["-5", "0", "NaN", "Infinity", True, None, "1,45", {}]),
    ],
)
async def test_no_order_at_an_unusable_price(shop: Shop, daemon: Daemon, rental: RentalServer, quote: Any) -> None:
    rental.quote |= quote
    await shop.send(await shop.payout())
    assert rental.orders == {}
    assert len(daemon.sent) == 1


async def test_order_id_can_not_change_the_address_of_a_request(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    rental.delivers = False
    answer = rental.answer
    rental.answer = lambda path, body: {**answer(path, body), "operationId": "../../x"}  # type: ignore[method-assign]
    try:
        await shop.send(await shop.payout())
    finally:
        del rental.answer
    assert {path for path, _, _ in rental.requests} == {ESTIMATE, EXECUTE}
    assert len(daemon.sent) == 1


async def test_price_above_the_maximum_fee_of_the_payout(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    payout = await shop.payout(max_fee="1")
    await shop.send(payout)
    assert rental.orders == {}
    # Bitcart itself refuses it too: burning costs more than the maximum fee
    assert daemon.sent == []
    assert await shop.status(payout) == "pending"


async def test_energy_that_is_there_is_used(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    daemon.energy = 64_285
    await shop.send(await shop.payout())
    assert rental.requests == []
    assert len(daemon.sent) == 1


async def test_nothing_is_rented_for_a_transfer_that_would_revert(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    daemon.energy_used = 8_624
    await shop.send(await shop.payout())
    assert rental.requests == []


@pytest.mark.parametrize("wallet", [{"contract": ""}, {"contract": "TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf"}])
async def test_other_wallets_are_left_alone(
    shop: Shop, client: AsyncClient, daemon: Daemon, rental: RentalServer, wallet: dict[str, Any]
) -> None:
    token = shop.headers["Authorization"].removeprefix("Bearer ")
    shop.store = await create_store(client, token, None, {"currency": "trx", "xpub": PRIVATE_KEY, **wallet})
    currency = "TRX" if not wallet["contract"] else "USDT"
    payout = await shop.payout(currency=currency)
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert rental.requests == []


@pytest.mark.parametrize("status", ["failed", "voided", "expired", "completed"])
async def test_order_without_energy_on_chain_is_not_trusted(
    shop: Shop, daemon: Daemon, rental: RentalServer, status: str
) -> None:
    rental.delivers = False
    rental.final_status = status
    await shop.send(await shop.payout())
    assert len(rental.orders) == 1
    assert len(daemon.sent) == 1


async def test_list_of_payouts_waits_and_pays_once_when_no_energy_comes(
    shop: Shop, daemon: Daemon, rental: RentalServer
) -> None:
    rental.delivers = False
    payouts = [await shop.payout() for _ in range(5)]
    started = time.monotonic()
    await shop.send(*payouts)
    assert time.monotonic() - started < 8
    assert len(rental.orders) == 1
    assert len(daemon.sent) == 5


async def test_rental_starts_again_after_the_pause(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    rental.delivers = False
    await shop.send(await shop.payout())
    lifetime = await shop.redis.ttl("tron_energy:pause")
    assert 290 < lifetime <= 300
    await shop.redis.delete("tron_energy:pause")
    rental.delivers = True
    await shop.send(await shop.payout())
    assert len(rental.orders) == 2
    assert len(daemon.sent) == 2


async def test_used_up_order_neither_orders_again_nor_pauses(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    payout = await shop.payout()
    rental.orders[load_module("modules/tronergy/tron_energy/rental.py").order_key(payout)] = {}
    rental.first_status = "completed"
    await shop.send(payout)
    assert len(rental.orders) == 1
    assert len(daemon.sent) == 1
    assert not await shop.redis.exists("tron_energy:pause")


async def test_daemon_that_hangs_ends_the_rental_in_time(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    payout = await shop.payout()
    daemon.hangs_on = "get_default_gas"
    started = time.monotonic()
    await shop.send(payout)
    assert time.monotonic() - started < 6
    assert len(daemon.sent) == 1


async def test_second_click_does_not_send_twice(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    rental.delay = 0.3
    payout = await shop.payout()

    async def click_later() -> None:
        await asyncio.sleep(0.2)
        await shop.send(payout)

    await asyncio.gather(shop.send(payout), click_later())
    assert len(daemon.sent) == 1
    assert len(rental.orders) == 1
    assert await shop.status(payout) == "sent"


async def test_second_click_during_a_long_wait_does_not_send_twice(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    rental.delivers = False
    daemon.broadcast_seconds = 1.5
    payout = await shop.payout()

    async def click_again() -> None:
        while not rental.orders:
            await asyncio.sleep(0.01)
        await shop.send(payout)

    await asyncio.gather(shop.send(payout), click_again())
    assert len(daemon.sent) == 1
    assert await shop.status(payout) == "sent"


async def test_payout_cancelled_during_the_wait_is_not_sent(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    rental.delay = 0.35
    payout = await shop.payout()

    async def cancel_later() -> None:
        while not rental.requests:
            await asyncio.sleep(0.01)
        await shop.command("cancel", payout)

    await asyncio.gather(shop.send(payout), cancel_later())
    assert daemon.sent == []
    assert await shop.status(payout) == "cancelled"


async def test_parallel_payouts_of_a_wallet_get_their_own_energy(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    payouts = [await shop.payout() for _ in range(2)]
    await asyncio.gather(*(shop.send(payout) for payout in payouts))
    assert len(rental.orders) == 2
    assert len(daemon.sent) == 2


async def test_redis_failure_means_an_ordinary_payout(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = Redis.from_url("redis://127.0.0.1:1/0")
    monkeypatch.setattr(shop.plugin, "redis", broken)
    payout = await shop.payout()
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert rental.requests == []
    assert len(daemon.sent) == 1


async def test_failed_transfer_is_not_repeated(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = []

    async def fail(*args: Any) -> None:
        calls.append(args)
        raise RuntimeError("node refused")

    monkeypatch.setattr(shop.plugin.manager, "broadcast_tx_flow", fail)
    payout = await shop.payout()
    await shop.send(payout)
    assert len(calls) == 1
    assert await shop.status(payout) == "failed"
    daemon.energy = 0
    await shop.send(payout)
    assert len(rental.orders) == 1


async def test_keys_are_not_logged(shop: Shop, rental: RentalServer, monkeypatch: pytest.MonkeyPatch) -> None:
    lines: list[str] = []

    class Log:
        def __getattr__(self, name: str) -> Any:
            return lambda *args, **kwargs: lines.append(f"{args}{kwargs}")

    monkeypatch.setattr(load_module("modules/tronergy/tron_energy/plugin.py"), "logger", Log())
    monkeypatch.setattr(load_module("modules/tronergy/tron_energy/rental.py"), "logger", Log())
    for faults in ([500, 401], ["hang"] * 1000, []):
        rental.faults[EXECUTE] = faults
        await shop.redis.delete("tron_energy:pause")
        await shop.send(await shop.payout())
    assert len(lines) >= 4
    assert KEY not in str(lines)
    assert PRIVATE_KEY not in str(lines)
    assert KEY not in repr(await shop.plugin.get_plugin_settings())


async def test_wallet_that_can_not_be_closed_does_not_stop_the_payout(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    close_wallet = shop.plugin.manager.close_wallet
    failures = ["once"]

    async def fail_once(coin: Any) -> None:
        if failures:
            failures.pop()
            raise RuntimeError
        await close_wallet(coin)

    monkeypatch.setattr(shop.plugin.manager, "close_wallet", fail_once)
    payout = await shop.payout()
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert len(daemon.sent) == 1


@pytest.mark.parametrize("all_users", [False, True])
async def test_other_users_spend_the_balance_only_if_the_admin_allows_it(
    shop: Shop, client: AsyncClient, daemon: Daemon, rental: RentalServer, all_users: bool
) -> None:
    if all_users:
        await shop.configure(all_users=True)
    user = await create_user(client, token=shop.headers["Authorization"].removeprefix("Bearer "), is_superuser=False)
    token = (await create_token(client, user))["access_token"]
    store = await create_store(client, token, None, {"currency": "trx", "xpub": PRIVATE_KEY, "contract": USDT})
    other = Shop(client, token, store, shop.redis, shop.plugin)
    payout = await other.payout()
    await other.send(payout)
    assert await other.status(payout) == "sent"
    assert len(daemon.sent) == 1
    assert len(rental.orders) == int(all_users)


@pytest.mark.parametrize("answers", [["lost", 400], ["lost", 404], ["hang", 409], [500, 422], ["no id"]])
async def test_energy_of_an_order_with_a_lost_answer_is_used(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch, answers: list[Any]
) -> None:
    rental.delivers = False
    answer, call = rental.answer, daemon.call
    energy_at_broadcast = []

    def answer_and_deliver_later(path: str, body: Any) -> dict[str, Any]:
        return {"ok": True} if path == EXECUTE and answers == ["no id"] else answer(path, body)

    def note_energy(method: str, args: list[Any]) -> Any:
        if method == "broadcast":
            energy_at_broadcast.append(daemon.energy)
        return call(method, args)

    monkeypatch.setattr(rental, "answer", answer_and_deliver_later)
    monkeypatch.setattr(daemon, "call", note_energy)
    if answers != ["no id"]:
        rental.faults[EXECUTE] = [answers[0]] + [answers[1]] * 100

    async def deliver() -> None:
        while not any(path == EXECUTE for path, _, _ in rental.requests):
            await asyncio.sleep(0.01)
        await asyncio.sleep(1.1)
        daemon.energy = 64_285

    await asyncio.gather(shop.send(await shop.payout()), deliver())
    assert energy_at_broadcast == [64_285]


async def test_deeply_nested_answer_does_not_end_the_wait(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Json:
        @staticmethod
        def loads(content: bytes) -> Any:
            # A long row of brackets does this in the real parser
            return json.loads(b"[" * 100_000 if b'"operation":' in content else content)

    rental.delivers = False
    monkeypatch.setattr(load_module("modules/tronergy/tron_energy/rental.py"), "json", Json)
    call = daemon.call
    energy_at_broadcast = []

    def note_energy(method: str, args: list[Any]) -> Any:
        if method == "broadcast":
            energy_at_broadcast.append(daemon.energy)
        return call(method, args)

    monkeypatch.setattr(daemon, "call", note_energy)

    async def deliver() -> None:
        while not any(path.startswith(OPERATION) for path, _, _ in rental.requests):
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.3)
        daemon.energy = 64_285

    await asyncio.gather(shop.send(await shop.payout()), deliver())
    assert energy_at_broadcast == [64_285]


async def test_payout_approved_during_the_wait_is_sent(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    rental.delay = 0.35
    payout = await shop.payout()

    async def approve_later() -> None:
        while not rental.requests:
            await asyncio.sleep(0.01)
        await shop.command("approve", payout)

    await asyncio.gather(shop.send(payout), approve_later())
    assert len(daemon.sent) == 1
    assert await shop.status(payout) == "sent"


async def test_payout_edited_during_the_wait_is_not_sent_to_the_old_address(
    shop: Shop, client: AsyncClient, daemon: Daemon, rental: RentalServer
) -> None:
    rental.delay = 0.35
    payout = await shop.payout()

    async def edit_later() -> None:
        while not rental.requests:
            await asyncio.sleep(0.01)
        response = await client.patch(f"/payouts/{payout}", json={"destination": WALLET, "amount": "7"}, headers=shop.headers)
        assert response.status_code == 200, response.text

    await asyncio.gather(shop.send(payout), edit_later())
    assert daemon.sent == []
    assert await shop.status(payout) == "pending"
    await shop.send(payout)
    assert [tx["to"] for tx in daemon.sent] == [WALLET]


async def test_payout_deleted_during_the_wait_stays_deleted(
    shop: Shop, client: AsyncClient, daemon: Daemon, rental: RentalServer
) -> None:
    rental.delay = 0.35
    deleted, other = await shop.payout(), await shop.payout()

    async def delete_later() -> None:
        while not rental.requests:
            await asyncio.sleep(0.01)
        assert (await client.delete(f"/payouts/{deleted}", headers=shop.headers)).status_code == 200

    await asyncio.gather(shop.send(deleted, other), delete_later())
    assert len(daemon.sent) == 1
    assert (await client.get(f"/payouts/{deleted}", headers=shop.headers)).status_code == 404
    assert await shop.status(other) == "sent"


@pytest.mark.parametrize("changed", ["PayoutRepository", "USDT_CONTRACT", "redis"])
async def test_changed_bitcart_code_means_an_ordinary_payout(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch, changed: str
) -> None:
    class Changed:
        def __ne__(self, other: object) -> bool:
            raise AttributeError

    payout = await shop.payout()
    target = shop.plugin if changed == "redis" else load_module("modules/tronergy/tron_energy/plugin.py")
    monkeypatch.setattr(target, changed, Changed())
    await shop.send(payout)
    assert await shop.status(payout) == "sent"
    assert len(daemon.sent) == 1
    assert rental.requests == []


async def test_waiting_for_another_payout_does_not_pause_the_rental(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    module = load_module("modules/tronergy/tron_energy/rental.py")
    settings = await shop.plugin.get_plugin_settings()

    class Server:
        def __getattr__(self, method: str) -> Any:
            async def call(*args: Any) -> Any:
                return daemon.call(method, list(args))

            return call

    # Almost half of the time is gone before this payout has its turn
    rental.delay = 0.1
    deadline = time.monotonic() + settings.timeout_seconds / 2 + 0.05
    with pytest.raises(module.RentalUnavailable, match="too little time") as error:
        await module.rent_energy(settings, Server(), "{}", "key", None, deadline)
    assert not isinstance(error.value, module.RentalTimeout)
    assert rental.orders == {}


async def test_nothing_is_rented_for_a_wallet_without_a_private_key(
    shop: Shop, daemon: Daemon, rental: RentalServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    call = daemon.call

    def refuse_to_sign(method: str, args: list[Any]) -> Any:
        if method == "signtransaction":
            raise RuntimeError
        return call(method, args)

    monkeypatch.setattr(daemon, "call", refuse_to_sign)
    payout = await shop.payout()
    await shop.send(payout)
    assert await shop.status(payout) == "failed"
    assert daemon.sent == []
    assert rental.orders == {}


async def test_maximum_fee_covers_the_rent_and_the_bandwidth(shop: Shop, daemon: Daemon, rental: RentalServer) -> None:
    await shop.send(await shop.payout(max_fee="1.6"))
    assert rental.orders == {}
    await shop.send(await shop.payout(max_fee="1.8"))
    assert len(rental.orders) == 1


async def test_other_bitcart_version_turns_the_plugin_off(app: FastAPI, monkeypatch: pytest.MonkeyPatch) -> None:
    container = app.state.dishka_container
    manager = await container.get(PayoutManager)

    async def send_payout(payout: Any, private_key: Any, new_argument: Any) -> None:
        pass

    monkeypatch.setattr(manager, "send_payout", send_payout)
    plugin = load_module("modules/tronergy/tron_energy/plugin.py").Plugin("modules/tronergy/tron_energy")
    plugin._set_context(PluginContext(await container.get(PluginRegistry), container))
    await plugin.startup()
    assert manager.send_payout is send_payout
