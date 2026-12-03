from __future__ import annotations

import asyncio
import random
import re
from collections.abc import Awaitable, Callable
from typing import TypeVar

from app.exchanges.capabilities import is_invalid_symbol_error
from app.utils.logging import get_logger

logger = get_logger(__name__)
T = TypeVar("T")

_URL_RE = re.compile(r"wss?://\S+")
_TOKEN_RE = re.compile(r"(token=)[^&\s]+", re.IGNORECASE)


def short_error(exc: BaseException) -> str:
    """Drop websocket URLs and access tokens before the text reaches the log."""
    text = _URL_RE.sub("wss://…", str(exc))
    text = _TOKEN_RE.sub(r"\1…", text)
    text = " ".join(text.split())
    if len(text) > 240:
        return text[:240] + "…"
    return text or type(exc).__name__


def _retry_floor(exc: BaseException, base_delay: float) -> float:
    """Exchanges answer 1008 / 429 when too many sockets reconnect at once."""
    text = str(exc).lower()
    if "1008" in text or "429" in text or "too many" in text or "policy violation" in text:
        return max(base_delay, 20.0)
    return base_delay


class PermanentStreamError(RuntimeError):
    """Raised when reconnecting is pointless (invalid symbol, missing dependency, …)."""


class TransientStreamPause(RuntimeError):
    """Max reconnect attempts reached — hub should resume after a cooldown."""


async def with_exponential_backoff(
    coro_factory: Callable[[], Awaitable[T]],
    *,
    name: str = "task",
    base_delay: float = 2.0,
    max_delay: float = 300.0,
    max_attempts: int | None = None,
    stop_on_invalid_symbol: bool = True,
) -> T:
    attempt = 0
    while True:
        try:
            return await coro_factory()
        except asyncio.CancelledError:
            raise
        except PermanentStreamError:
            raise
        except TransientStreamPause:
            raise
        except Exception as exc:
            attempt += 1
            detail = short_error(exc)
            if stop_on_invalid_symbol and is_invalid_symbol_error(exc):
                logger.error("%s permanent error (invalid symbol): %s", name, detail)
                raise PermanentStreamError(detail) from exc
            msg = detail.lower()
            if "protobuf" in msg or "no module named 'google'" in msg:
                logger.error("%s dependency error: %s", name, detail)
                raise PermanentStreamError(detail) from exc

            if max_attempts is not None and attempt >= max_attempts:
                logger.error("%s failed after %s attempts: %s", name, attempt, detail)
                raise TransientStreamPause(f"max attempts ({max_attempts}): {detail}") from exc

            floor = _retry_floor(exc, base_delay)
            delay = min(max_delay, floor * (2 ** min(attempt - 1, 8)))
            delay *= 0.5 + random.random()
            if attempt <= 3 or attempt % 10 == 0:
                logger.warning(
                    "%s error (attempt %s): %s; retry in %.1fs", name, attempt, detail, delay
                )
            await asyncio.sleep(delay)
