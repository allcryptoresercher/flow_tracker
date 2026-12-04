"""Accumulation and distribution inside a narrow range.

The state is separate from the buying/selling series. It opens after two
confirming checks, is edited while it holds, closes silently when the flow
condition fails inside the range, and announces an exit after two candles
close beyond the frozen bounds.
"""

from __future__ import annotations

from dataclasses import dataclass

from app.analytics.flow import MIN_ALERT_DELTA_USD

ACCUMULATION = "accumulation"
DISTRIBUTION = "distribution"

ENTER = "enter"
EDIT = "edit"
EXIT_UP = "exit_up"
EXIT_DOWN = "exit_down"
CLOSE = "close"

R_MIN = 0.15
Z_MIN = 2.0
ER_MAX = 0.5
PARTS_NEED = 3


@dataclass
class RangeView:
    r: float
    z: float
    pos_parts: int
    neg_parts: int
    range_pct: float
    p40: float | None
    er: float | None
    high: float
    low: float
    close: float
    ready: bool


@dataclass
class RangeState:
    kind: str | None = None
    started_at: float = 0.0
    low: float = 0.0
    high: float = 0.0
    confirm_count: int = 0
    pending: str | None = None
    outside_count: int = 0
    outside_side: str | None = None
    message_id: int | None = None
    message_at: float = 0.0
    windows_seen: int = 0


def accumulation_visible(kind: str | None, agg_delta: float) -> bool:
    """Accumulation is announced only when the aggregate delta is at least $200."""
    return kind != ACCUMULATION or agg_delta >= MIN_ALERT_DELTA_USD


def candidate(view: RangeView) -> str | None:
    if not view.ready or view.p40 is None or view.er is None:
        return None
    if view.range_pct > view.p40 or view.er > ER_MAX:
        return None
    if view.r >= R_MIN and view.z >= Z_MIN and view.pos_parts >= PARTS_NEED:
        return ACCUMULATION
    if view.r <= -R_MIN and view.z >= Z_MIN and view.neg_parts >= PARTS_NEED:
        return DISTRIBUTION
    return None


def step(state: RangeState, view: RangeView, now: float, candle_closes: list[float]) -> str | None:
    """Return the event for this check, or None when nothing is sent."""
    if state.kind:
        side = _break_side(state, candle_closes)
        if side == "up":
            return EXIT_UP
        if side == "down":
            return EXIT_DOWN
        if view.close and state.low <= view.close <= state.high and candidate(view) != state.kind:
            state.kind = None
            state.pending = None
            state.confirm_count = 0
            state.message_id = None
            return CLOSE
        if candidate(view) == state.kind:
            return EDIT
        if view.close and (view.close < state.low or view.close > state.high):
            return EDIT
        state.kind = None
        state.pending = None
        state.confirm_count = 0
        state.message_id = None
        return CLOSE

    want = candidate(view)
    if want is None:
        state.pending = None
        state.confirm_count = 0
        return None
    if state.pending != want:
        state.pending = want
        state.confirm_count = 1
        return None
    state.confirm_count += 1
    if state.confirm_count < 2:
        return None
    state.kind = want
    state.started_at = now
    state.low = view.low
    state.high = view.high
    state.pending = None
    state.confirm_count = 0
    state.outside_count = 0
    state.outside_side = None
    state.message_id = None
    state.message_at = now
    return ENTER


def _break_side(state: RangeState, closes: list[float]) -> str | None:
    if len(closes) < 2 or state.high <= 0:
        return None
    above = all(c > state.high for c in closes[-2:])
    below = all(c < state.low for c in closes[-2:])
    if above:
        return "up"
    if below:
        return "down"
    return None


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * pct / 100.0
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    frac = rank - lo
    return ordered[lo] * (1 - frac) + ordered[hi] * frac


def percentile_rank(values: list[float], current: float) -> float | None:
    if not values:
        return None
    below = sum(1 for value in values if value <= current)
    return below / len(values) * 100.0


def efficiency(closes: list[float]) -> float | None:
    if len(closes) < 2:
        return None
    path = 0.0
    for left, right in zip(closes, closes[1:]):
        path += abs(right - left)
    if path <= 0:
        return 0.0
    return abs(closes[-1] - closes[0]) / path
