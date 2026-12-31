import asyncio
import inspect
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from typing import Any, cast

from fastapi import FastAPI
from redis.exceptions import RedisError

from api import models
from api.constants import SENT_PAYOUT_STATUSES, PayoutStatus
from api.plugins import BasePlugin, DIScope, get_plugin_logger
from api.redis import Redis
from api.services.crud.repositories import PayoutRepository
from api.services.payout_manager import PayoutManager

from . import rental
from .schemas import EnergySettings

logger = get_plugin_logger(__name__)

# The contract exists only on mainnet, so this check also keeps test networks out
USDT_CONTRACT = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
PAUSE_KEY = "tron_energy:pause"
PAUSE_SECONDS = 300
SHORT_TIMEOUT = 3
# How long a lock outlives the rental if the process dies while it sends a payout
SEND_SECONDS = 180

SendPayout = Callable[[models.Payout, str | None], Awaitable[None]]


class Plugin(BasePlugin):
    name = "tron_energy"

    def setup_app(self, app: FastAPI) -> None:
        pass

    async def startup(self) -> None:
        self.register_settings(EnergySettings)
        manager = await self.container.get(PayoutManager)
        if not all(hasattr(manager, name) for name in ("prepare_payout_details", "prepare_tx", "close_wallet")) or list(
            inspect.signature(manager.send_payout).parameters
        ) != ["payout", "private_key"]:
            logger.error("This Bitcart version sends payouts in another way. Energy rental is off")
            return
        self.manager = manager
        self.redis = await self.container.get(Redis)
        self.send_original: SendPayout = manager.send_payout
        manager.send_payout = self.send_payout  # type: ignore[method-assign]

    async def shutdown(self) -> None:
        pass

    async def worker_setup(self) -> None:
        pass

    async def send_payout(self, payout: models.Payout, private_key: str | None = None) -> None:
        settings = None
        try:
            settings = await self.active_settings(payout)
        except Exception as e:
            logger.error(f"Energy rental doesn't fit this Bitcart version: {type(e).__name__}")
        if settings is None:
            return await self.send_original(payout, private_key)
        deadline = time.monotonic() + settings.timeout_seconds
        lifetime = settings.timeout_seconds + SEND_SECONDS
        # Renting makes the time between "send" and the broadcast longer. Without this
        # lock a second click in that time would send the payout twice.
        async with self.lock(f"payout:{payout.id}", lifetime, 0) as locked:
            if locked is None:
                return await self.send_original(payout, private_key)
            try:
                before = await self.stored_state(payout) if locked else None
            except Exception as e:
                logger.error(f"Payout {payout.id} can't be read, not renting: {type(e).__name__}")
                return await self.send_original(payout, private_key)
            if before is None or before[0] in SENT_PAYOUT_STATUSES:
                logger.warning(f"Payout {payout.id} is sent already or is being sent, skipping it")
                return None
            # One payout of a wallet at a time, so that they don't use each other's energy
            wait = settings.timeout_seconds / 2
            async with self.lock(f"wallet:{payout.wallet_id}", lifetime, wait) as wallet_locked:
                if wallet_locked:
                    await self.try_to_rent(settings, payout, private_key, deadline)
                after = await self.stored_state(payout)
                approved = after and after[0] == PayoutStatus.APPROVED and before[0] == PayoutStatus.PENDING
                if after is None or after[1:] != before[1:] or (after[0] != before[0] and not approved):
                    logger.warning(f"Payout {payout.id} was changed in the meantime, not sending it")
                    return None
                return await self.send_original(payout, private_key)

    async def active_settings(self, payout: models.Payout) -> EnergySettings | None:
        wallet = payout.wallet
        if (
            not wallet
            or wallet.currency.lower() != "trx"
            or wallet.contract != USDT_CONTRACT
            or payout.status in SENT_PAYOUT_STATUSES
        ):
            return None
        try:
            settings = cast(EnergySettings, await self.get_plugin_settings())
        except Exception as e:
            logger.error(f"Energy rental settings can't be read: {type(e).__name__}")
            return None
        if not settings.enabled or not settings.api_key:
            return None
        # The orders are paid from one balance, and by default anybody can register on a Bitcart server
        if not settings.all_users and not (payout.user and payout.user.is_superuser):
            return None
        return settings

    async def stored_state(self, payout: models.Payout) -> tuple[Any, ...] | None:
        """What must not change while the payout waits, the status first. None if it was deleted"""
        async with self.container(scope=DIScope.REQUEST) as container:
            repository = await container.get(PayoutRepository)
            stored = await repository.get_one_or_none(id=payout.id)
            if stored is None:
                return None
            return (stored.status, stored.destination, stored.amount, stored.currency, stored.max_fee, stored.wallet_id)

    async def try_to_rent(
        self, settings: EnergySettings, payout: models.Payout, private_key: str | None, deadline: float
    ) -> None:
        coin = None
        try:
            # The daemon client waits up to 5 minutes, so the limit is around everything
            async with asyncio.timeout(deadline - time.monotonic()):
                if await self.redis.exists(PAUSE_KEY):
                    logger.info("Energy rental is paused after a timeout, burning TRX")
                    return
                details = await self.manager.prepare_payout_details(payout, private_key)
                if details is None:
                    return
                coin, wallet, destination, amount, max_fee, divisibility = details
                raw_tx = await self.manager.prepare_tx(coin, wallet, destination, amount, divisibility)
                key = rental.order_key(payout.id)
                await rental.rent_energy(settings, coin.server, raw_tx, key, max_fee, deadline)
        except (rental.RentalTimeout, TimeoutError) as e:
            # Otherwise each payout of a long list would wait, and maybe pay, again
            logger.warning(
                f"No energy for payout {payout.id} in time, burning TRX: {e}. Not renting for {PAUSE_SECONDS} seconds"
            )
            await self.pause()
        except rental.RentalUnavailable as e:
            logger.warning(f"No energy for payout {payout.id}, burning TRX: {e}")
        except Exception as e:
            logger.error(f"Energy rental for payout {payout.id} failed, burning TRX: {type(e).__name__}")
        finally:
            if coin is not None:
                with suppress(Exception):
                    async with asyncio.timeout(SHORT_TIMEOUT):
                        await self.manager.close_wallet(coin)

    async def pause(self) -> None:
        with suppress(RedisError, TimeoutError):
            async with asyncio.timeout(SHORT_TIMEOUT):
                await self.redis.set(PAUSE_KEY, "1", ex=PAUSE_SECONDS)

    @asynccontextmanager
    async def lock(self, name: str, lifetime: float, wait: float) -> AsyncGenerator[bool | None]:
        """
        Gives True for a lock, False if another process has it, None if Redis is down.
        Bitcart has several API processes, so a lock in memory isn't enough.
        """
        locked: bool | None = None
        with suppress(Exception):
            async with asyncio.timeout(wait + SHORT_TIMEOUT):
                lock = self.redis.lock(f"tron_energy:{name}", timeout=lifetime, sleep=0.2)
                locked = await lock.acquire(blocking=wait > 0, blocking_timeout=wait or None)
        try:
            yield locked
        finally:
            # An error here must not reach Bitcart: it would mark a sent payout as failed
            if locked:
                with suppress(Exception):
                    async with asyncio.timeout(SHORT_TIMEOUT):
                        await lock.release()
