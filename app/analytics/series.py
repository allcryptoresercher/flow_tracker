"""One directional run of signals on a single timeframe.

A series opens on the first confirmed BUYING or SELLING signal, is edited in
place while the direction holds, and closes without a message after eight
windows without a signal or when the state falls back to NEUTRAL.
"""

from __future__ import annotations

from dataclasses import dataclass

from app.analytics.flow import SERIES_GAP_WINDOWS, SERIES_MESSAGE_MAX_AGE

START = "start"
FLIP = "flip"
EDIT = "edit"
RENEW = "renew"
SKIP = "skip"


@dataclass
class Series:
    direction: str | None = None
    started_at: float = 0.0
    last_signal_at: float = 0.0
    signals: int = 0
    start_price: float = 0.0
    message_id: int | None = None
    message_at: float = 0.0
    last_new_message_at: float = 0.0
    prev_direction: str | None = None
    prev_sec: float = 0.0
    prev_signals: int = 0
    prev_price_pct: float | None = None


def expire(series: Series, now: float, window_sec: int) -> bool:
    """Close a stale series. The next signal is a fresh start."""
    if series.direction is None or series.last_signal_at <= 0:
        return False
    if now - series.last_signal_at <= SERIES_GAP_WINDOWS * window_sec:
        return False
    series.direction = None
    series.message_id = None
    series.signals = 0
    return True


def plan(series: Series, direction: str, now: float, window_sec: int, cooldown: float) -> str:
    expire(series, now, window_sec)
    if series.direction is None:
        if _cooled(series, now, cooldown):
            return SKIP
        return START
    if series.direction != direction:
        return FLIP
    if series.message_id and now - series.message_at < SERIES_MESSAGE_MAX_AGE:
        return EDIT
    if _cooled(series, now, cooldown):
        return SKIP
    return RENEW


def _cooled(series: Series, now: float, cooldown: float) -> bool:
    if series.last_new_message_at <= 0:
        return False
    return (now - series.last_new_message_at) < cooldown


def open_series(series: Series, direction: str, now: float, price: float, last_price: float) -> None:
    if series.direction in ("BUYING", "SELLING") and series.direction != direction:
        series.prev_direction = series.direction
        series.prev_sec = max(0.0, now - series.started_at) if series.started_at else 0.0
        series.prev_signals = series.signals
        series.prev_price_pct = price_move_pct(series.start_price, last_price)
    else:
        series.prev_direction = None
        series.prev_sec = 0.0
        series.prev_signals = 0
        series.prev_price_pct = None
    series.direction = direction
    series.started_at = now
    series.last_signal_at = now
    series.signals = 1
    series.start_price = price
    series.message_id = None
    series.message_at = now
    series.last_new_message_at = now


def touch(series: Series, now: float) -> None:
    series.last_signal_at = now
    series.signals += 1


def price_move_pct(start: float, last: float) -> float | None:
    if start <= 0 or last <= 0:
        return None
    return (last - start) / start * 100.0


def against_price(direction: str, start: float, last: float, median_range_pct: float | None) -> bool:
    """Price ran against the flow by at least the coin's own median range."""
    move = price_move_pct(start, last)
    if move is None or median_range_pct is None or median_range_pct <= 0:
        return False
    if direction == "BUYING":
        return -move >= median_range_pct
    if direction == "SELLING":
        return move >= median_range_pct
    return False
