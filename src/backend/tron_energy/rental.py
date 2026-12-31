"""
Rents energy for a USDT transfer instead of burning TRX for it.

Rental never decides if a transfer happens. rent_energy() either returns when the
merchant's own node shows the energy, or raises, and the caller sends the payout
the usual way in both cases. Nothing here broadcasts anything.
"""

import asyncio
import json
import time
import uuid
from decimal import Decimal, InvalidOperation
from typing import Any

from aiohttp import ClientError, ClientSession, ClientTimeout

from api.plugins import get_plugin_logger

from .schemas import EnergySettings

logger = get_plugin_logger(__name__)

MIN_ORDER_ENERGY = 32_000
# A USDT transfer takes at least 64,000. The daemon reports a transfer that would
# revert as a cheap one, so a lower number means that there is nothing to rent for.
MIN_TRANSFER_ENERGY = 40_000
RENTAL_DURATION_SECONDS = 3600
REQUEST_TIMEOUT = 10.0
POLL_INTERVAL = 2.0
MAX_ANSWER_BYTES = 65_536
NETWORK_TRX_PER_BYTE = Decimal("0.001")
# Twice the price of the network, as room for a change of it
BANDWIDTH_TRX_PER_BYTE = Decimal("0.002")
FAILED_STATUSES = ("failed", "voided", "expired")


class RentalUnavailable(Exception):
    pass


class RentalTimeout(RentalUnavailable):
    pass


def order_key(payout_id: str) -> str:
    """
    Same key for repeated attempts to send one payout within an hour, so that they
    find the first order and don't pay twice.
    """
    hour = int(time.time() // RENTAL_DURATION_SECONDS)
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"bitcart:payout:{payout_id}:{hour}"))


async def rent_energy(
    settings: EnergySettings, server: Any, raw_tx: str, key: str, max_fee: Decimal | None, deadline: float
) -> None:
    """
    raw_tx is an unsigned copy of the transfer, used only to ask the daemon what it
    would cost. deadline is in time.monotonic().
    """
    started = time.monotonic()
    energy_needed = int(await server.get_default_gas(raw_tx))
    if energy_needed < MIN_TRANSFER_ENERGY:
        raise RentalUnavailable("the transfer would revert")
    size = int(await server.get_tx_size(raw_tx))
    bandwidth_cost = size * BANDWIDTH_TRX_PER_BYTE
    # What the daemon expects to burn for the energy that the wallet doesn't have
    burn_cost = Decimal(str(await server.get_default_fee(raw_tx))) - bandwidth_cost
    if burn_cost <= 0:
        logger.info("The wallet has enough energy, not renting")
        return

    try:
        # Only a test, the signed copy is thrown away. A wallet without a private key would rent for nothing
        await server.signtransaction(raw_tx)
    except Exception:
        raise RentalUnavailable("the wallet can't sign the transfer") from None

    address = await server.getaddress()
    api = RentalApi(settings, deadline)
    payload = {"target_address": address, "energy_amount": max(energy_needed, MIN_ORDER_ENERGY)}
    quote = await api.request(
        "POST", "/chain_relayers/portal/estimate", {"chain": "tron", "mode": "delegate_energy", "payload": payload}
    )
    price = _price(quote)
    if price >= burn_cost:
        raise RentalUnavailable(f"renting costs {price} TRX, burning {burn_cost} TRX")
    if max_fee is not None and price + size * NETWORK_TRX_PER_BYTE > max_fee:
        raise RentalUnavailable(f"renting costs {price} TRX, more than the maximum fee of the payout")
    if deadline - time.monotonic() < settings.timeout_seconds / 2:
        # Another payout of the wallet may have used the time. That is no reason for a pause
        slow = time.monotonic() - started > settings.timeout_seconds / 4
        raise (RentalTimeout if slow else RentalUnavailable)("too little time left to wait for an order")

    operation = await api.request(
        "POST",
        "/chain_relayers/portal/execute",
        {
            "chain": "tron",
            "mode": "delegate_energy",
            "payload": {**payload, "duration_seconds": RENTAL_DURATION_SECONDS},
            "idempotencyKey": key,
            "quoteId": quote["quoteId"],
        },
    )
    operation_id, status = operation.get("operationId"), operation.get("status")
    if not isinstance(operation_id, str) or not _is_plain_id(operation_id):
        # The order may be paid for. Its status can't be asked, but the node shows the energy
        operation_id = None
    logger.info(f"Renting {payload['energy_amount']} energy for {address} at {price} TRX, order {operation_id}")

    await _wait_for_energy(api, server, raw_tx, bandwidth_cost, operation_id, status)


async def _wait_for_energy(
    api: "RentalApi", server: Any, raw_tx: str, bandwidth_cost: Decimal, operation_id: str | None, status: str | None
) -> None:
    # A repeated key returns the first order. Its energy may be used up already
    repeated = status == "completed"
    if repeated:
        api.deadline = min(api.deadline, time.monotonic() + 5 * POLL_INTERVAL)
    while True:
        if Decimal(str(await server.get_default_fee(raw_tx))) <= bandwidth_cost:
            logger.info(f"The energy of order {operation_id} is on chain")
            return
        if status in FAILED_STATUSES:
            raise RentalUnavailable(f"order {operation_id} is {status}")
        try:
            await api.sleep()
        except RentalTimeout:
            if repeated:
                raise RentalUnavailable(f"order {operation_id} is used up") from None
            raise
        if operation_id and status != "completed":
            status = await _order_status(api, operation_id) or status


def _price(quote: dict[str, Any]) -> Decimal:
    try:
        price = Decimal(str(quote["estimatedCostNative"]))
    except (KeyError, InvalidOperation):
        raise RentalUnavailable("the price is not usable") from None
    if quote.get("unit", "TRX") != "TRX" or not price.is_finite() or price <= 0:
        raise RentalUnavailable("the price is not usable")
    # Without a price lock the order costs what the energy costs when it is bought
    if not quote.get("quoteId"):
        raise RentalUnavailable("the price is not locked")
    return price


def _is_plain_id(value: str) -> bool:
    return 0 < len(value) <= 100 and value.isascii() and value.replace("-", "").replace("_", "").isalnum()


async def _order_status(api: "RentalApi", operation_id: str) -> str | None:
    """
    The order is paid for, so an unanswered question about it doesn't end the wait:
    the energy can still arrive, and the node shows it.
    """
    try:
        answer = await api.request("GET", f"/chain_relayers/portal/operations/{operation_id}", repeat=False)
        return str(answer["operation"]["status"])
    except (RentalUnavailable, KeyError, TypeError):
        logger.info(f"Status of order {operation_id} is unknown")
        return None


class RentalApi:
    def __init__(self, settings: EnergySettings, deadline: float) -> None:
        self.settings = settings
        self.deadline = deadline

    async def sleep(self) -> None:
        if time.monotonic() + POLL_INTERVAL >= self.deadline:
            raise RentalTimeout("the energy didn't arrive in time")
        await asyncio.sleep(POLL_INTERVAL)

    async def request(self, method: str, path: str, body: dict[str, Any] | None = None, repeat: bool = True) -> dict[str, Any]:
        """
        Repeats a request without a clear answer until the deadline. An order keeps
        its idempotency key, so repeating it can't buy the energy twice.
        """
        unclear = False
        while True:
            try:
                status, content = await self._send(method, path, body)
                if status in (200, 202):
                    answer = json.loads(content)
                    if isinstance(answer, dict):
                        return answer
                    raise ValueError
                error = f"HTTP {status}"
                if status != 429 and status < 500:
                    if unclear and body and "idempotencyKey" in body:
                        # A refusal of the repeated request says nothing about the first one
                        logger.warning(f"Energy rental {path}: {error} after an unclear answer, the order may exist")
                        return {}
                    raise RentalUnavailable(error)
            except (ClientError, TimeoutError, ValueError, RecursionError) as e:
                error = type(e).__name__
            unclear = True
            if not repeat:
                raise RentalUnavailable(error)
            logger.info(f"Energy rental {path}: {error}, repeating")
            try:
                await self.sleep()
            except RentalTimeout:
                raise RentalTimeout(f"no answer in time, last error: {error}") from None

    async def _send(self, method: str, path: str, body: dict[str, Any] | None) -> tuple[int, bytes]:
        # The total timeout includes the body, so an answer can't trickle in for hours
        timeout = ClientTimeout(total=min(REQUEST_TIMEOUT, max(self.deadline - time.monotonic(), 0.1)))
        async with (
            ClientSession(timeout=timeout) as session,
            session.request(
                method,
                f"{self.settings.api_url}{path}",
                json=body,
                headers={"x-api-key": self.settings.api_key, "User-Agent": "bitcart-tron-energy"},
                allow_redirects=False,
            ) as response,
        ):
            content = bytearray()
            async for chunk in response.content.iter_any():
                content += chunk
                if len(content) > MAX_ANSWER_BYTES:
                    raise ValueError
            return response.status, bytes(content)
