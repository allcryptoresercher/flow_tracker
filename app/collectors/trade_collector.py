from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable

from app.exchanges.base import NormalizedTrade
from app.exchanges.capabilities import is_invalid_symbol_error
from app.exchanges.ccxt_adapter import CcxtExchangeAdapter
from app.utils.logging import get_logger
from app.utils.reconnect import (
    PermanentStreamError,
    TransientStreamPause,
    short_error,
    with_exponential_backoff,
)

logger = get_logger(__name__)

OnTrade = Callable[[NormalizedTrade], Awaitable[None]]


class ExchangeTradeStream:
    """All symbols of one exchange share a single socket and a single reconnect."""

    def __init__(
        self,
        adapter: CcxtExchangeAdapter,
        on_trade: OnTrade,
        config,
    ) -> None:
        self.adapter = adapter
        self.on_trade = on_trade
        self.config = config
        self.symbols: set[str] = set()
        self.last_msg = time.time()
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()
        self._changed = asyncio.Event()
        self._seen: dict[str, set[str]] = defaultdict(set)

    def set_symbols(self, symbols: set[str]) -> None:
        symbols = set(symbols)
        if symbols == self.symbols:
            return
        self.symbols = symbols
        self._changed.set()

    def start(self) -> None:
        self._stop.clear()
        self.last_msg = time.time()
        self._task = asyncio.create_task(self._run(), name=f"trades-{self.adapter.name}")

    async def stop(self) -> None:
        self._stop.set()
        self._changed.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run(self) -> None:
        # Spread the first connect so twelve exchanges do not dial together.
        spread = (sum(ord(ch) for ch in self.adapter.name) % 12) * 0.4
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=spread)
            return
        except asyncio.TimeoutError:
            pass

        logger.info(
            "Starting trade stream %s (%s symbols)", self.adapter.name, len(self.symbols)
        )
        base_delay = float(self.config.get("reconnect", "base_delay", default=2.0))
        max_delay = float(self.config.get("reconnect", "max_delay", default=300.0))
        max_attempts = int(self.config.get("reconnect", "max_attempts_before_pause", default=30))
        resume_after = float(self.config.get("reconnect", "resume_after_sec", default=300))

        while not self._stop.is_set():
            if not self.symbols:
                self._changed.clear()
                await self._changed.wait()
                continue
            try:
                await with_exponential_backoff(
                    self._loop,
                    name=f"ws:{self.adapter.name}",
                    base_delay=base_delay,
                    max_delay=max_delay,
                    max_attempts=max_attempts,
                )
            except asyncio.CancelledError:
                raise
            except TransientStreamPause as exc:
                logger.error(
                    "Cooling down trade stream %s: %s",
                    self.adapter.name,
                    short_error(exc),
                )
                await asyncio.sleep(resume_after)
            except PermanentStreamError as exc:
                logger.error(
                    "Permanently stopping trade stream %s: %s",
                    self.adapter.name,
                    short_error(exc),
                )
                return
            except Exception:
                logger.exception("Trade stream fatal %s", self.adapter.name)
                await asyncio.sleep(5)

    async def _loop(self) -> None:
        exchange = self.adapter._exchange
        watch_many = getattr(exchange, "watch_trades_for_symbols", None)
        while not self._stop.is_set():
            symbols = sorted(self.symbols)
            if not symbols:
                return
            self._changed.clear()
            if watch_many is None:
                await self._watch_separately(symbols)
                return

            watch_task = asyncio.create_task(
                watch_many(symbols), name=f"watch-{self.adapter.name}"
            )
            change_task = asyncio.create_task(self._changed.wait())
            stop_task = asyncio.create_task(self._stop.wait())
            try:
                done, pending = await asyncio.wait(
                    {watch_task, change_task, stop_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except asyncio.CancelledError:
                watch_task.cancel()
                change_task.cancel()
                stop_task.cancel()
                raise

            for task in pending:
                task.cancel()
            if watch_task not in done:
                await _drain(watch_task)
            await _drain(change_task)
            await _drain(stop_task)

            if watch_task in done and not watch_task.cancelled():
                try:
                    trades = watch_task.result()
                except Exception as exc:
                    self._drop_bad_symbol(exc)
                    raise
                await self._handle(trades, symbols)
            if self._stop.is_set():
                return

    async def _watch_separately(self, symbols: list[str]) -> None:
        """Fallback for a client without a combined trade subscription."""
        queue: asyncio.Queue[list[dict] | None] = asyncio.Queue()

        async def _one(symbol: str) -> None:
            try:
                while not self._stop.is_set() and symbol in self.symbols:
                    batch = await self.adapter._exchange.watch_trades(symbol)
                    await queue.put(batch)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await queue.put(exc)  # type: ignore[arg-type]

        tasks = [asyncio.create_task(_one(symbol), name=f"watch-{self.adapter.name}-{symbol}") for symbol in symbols]
        try:
            while not self._stop.is_set():
                item = await queue.get()
                if isinstance(item, Exception):
                    self._drop_bad_symbol(item)
                    raise item
                await self._handle(item, symbols)
                if self._changed.is_set():
                    return
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _handle(self, trades: list[dict], fallback_symbols: list[str]) -> None:
        if not trades:
            return
        self.last_msg = time.time()
        fallback = fallback_symbols[0] if len(fallback_symbols) == 1 else ""
        for raw in trades:
            symbol = str(raw.get("symbol") or fallback)
            if not symbol:
                continue
            seen = self._seen[symbol]
            trade_id = str(raw.get("id") or f"{raw.get('timestamp')}-{raw.get('price')}-{raw.get('amount')}")
            if trade_id in seen:
                continue
            seen.add(trade_id)
            if len(seen) > 5000:
                self._seen[symbol] = set(list(seen)[-2500:])
            try:
                trade = self.adapter._to_normalized_trade(raw, symbol)
                await self.on_trade(trade)
            except Exception:
                logger.exception("Trade handler failed %s %s", self.adapter.name, symbol)

    def _drop_bad_symbol(self, exc: BaseException) -> None:
        if not is_invalid_symbol_error(exc):
            return
        text = str(exc)
        for symbol in list(self.symbols):
            compact = symbol.replace("/", "")
            if symbol in text or compact in text:
                self.symbols.discard(symbol)
                logger.error("Dropping %s %s: market rejected the symbol", self.adapter.name, symbol)


async def _drain(task: asyncio.Task) -> None:
    if task.done():
        try:
            task.exception()
        except (asyncio.CancelledError, asyncio.InvalidStateError):
            return
        return
    try:
        await task
    except (asyncio.CancelledError, Exception):
        return
