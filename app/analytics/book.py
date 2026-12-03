"""Minute aggregates. Raw trades are not stored."""

from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass

from app.analytics.flow import WindowStats


@dataclass
class Acc:
    buy_usd: float = 0.0
    sell_usd: float = 0.0
    sum_sq: float = 0.0
    trade_count: int = 0
    sell_base: float = 0.0
    high: float | None = None
    low: float | None = None
    close: float | None = None


class MinuteBook:
    def __init__(self) -> None:
        self.data: dict[tuple[str, str], dict[int, Acc]] = defaultdict(dict)
        self.dirty: set[tuple[str, str, int]] = set()
        self.last_trade: dict[tuple[str, str], float] = {}
        self.tape: dict[tuple[str, str], dict[int, tuple[float, float, float]]] = defaultdict(dict)

    def add(
        self,
        exchange: str,
        symbol: str,
        ts: float,
        side: str,
        cost: float,
        amount: float,
        price: float = 0.0,
    ) -> None:
        minute = int(ts) // 60 * 60
        key = (exchange, symbol)
        acc = self.data[key].get(minute)
        if acc is None:
            acc = Acc()
            self.data[key][minute] = acc
        if side == "sell":
            acc.sell_usd += cost
            acc.sell_base += amount
        else:
            acc.buy_usd += cost
        acc.sum_sq += cost * cost
        acc.trade_count += 1
        if price > 0:
            acc.high = price if acc.high is None else max(acc.high, price)
            acc.low = price if acc.low is None else min(acc.low, price)
            acc.close = price
            self._tape(exchange, symbol, minute, acc.high, acc.low, acc.close)
        self.dirty.add((exchange, symbol, minute))
        if ts > self.last_trade.get(key, 0.0):
            self.last_trade[key] = ts

    def load_acc(
        self,
        exchange: str,
        symbol: str,
        minute: int,
        *,
        buy_usd: float,
        sell_usd: float,
        sum_sq: float,
        trade_count: int,
        sell_base: float,
        high: float | None = None,
        low: float | None = None,
        close: float | None = None,
    ) -> None:
        key = (exchange, symbol)
        self.data[key][minute] = Acc(
            buy_usd=buy_usd,
            sell_usd=sell_usd,
            sum_sq=sum_sq,
            trade_count=trade_count,
            sell_base=sell_base,
            high=high,
            low=low,
            close=close,
        )
        if high and low and close:
            self._tape(exchange, symbol, minute, high, low, close)
        if trade_count:
            guess = float(minute + 59)
            now = time.time()
            if guess > now:
                guess = now
            if guess > self.last_trade.get(key, 0.0):
                self.last_trade[key] = guess

    def window(self, venues: list[tuple[str, str]], start: float, end: float) -> WindowStats:
        """Sum minute buckets that cover (start, end]. Resolution is one minute."""
        if end <= start:
            return WindowStats()
        buy = sell = sq = base = 0.0
        trades = 0
        for venue in venues:
            for minute, acc in self.data.get(venue, {}).items():
                # Minute M covers [M, M+60). Keep it when it overlaps (start, end].
                if minute < end and (minute + 60) > start:
                    buy += acc.buy_usd
                    sell += acc.sell_usd
                    sq += acc.sum_sq
                    base += acc.sell_base
                    trades += acc.trade_count
        return WindowStats(
            buy_usd=buy,
            sell_usd=sell,
            sum_sq=sq,
            trade_count=trades,
            sell_base=base,
        )

    def last_trade_ts(self, venues: list[tuple[str, str]]) -> float:
        ts = 0.0
        for venue in venues:
            ts = max(ts, self.last_trade.get(venue, 0.0))
        return ts

    def sum_since(
        self, venues: list[tuple[str, str]], since_ts: float
    ) -> tuple[float, float, float]:
        """Return (delta_usd, sell_base, vol_usd) from `since_ts`."""
        since_m = int(since_ts) // 60 * 60
        buy = sell = base = 0.0
        for venue in venues:
            for minute, acc in self.data.get(venue, {}).items():
                if minute >= since_m:
                    buy += acc.buy_usd
                    sell += acc.sell_usd
                    base += acc.sell_base
        return buy - sell, base, buy + sell

    def pop_dirty(self) -> list[tuple[str, str, int, Acc]]:
        rows: list[tuple[str, str, int, Acc]] = []
        for exchange, symbol, minute in list(self.dirty):
            acc = self.data.get((exchange, symbol), {}).get(minute)
            if acc is not None:
                rows.append((exchange, symbol, minute, acc))
        self.dirty.clear()
        return rows

    def note_price(
        self,
        exchange: str,
        symbol: str,
        minute: int,
        high: float,
        low: float,
        close: float,
    ) -> None:
        key = (exchange, symbol)
        acc = self.data[key].get(minute)
        if acc is None:
            acc = Acc()
            self.data[key][minute] = acc
        if high > 0:
            acc.high = high if acc.high is None else max(acc.high, high)
        if low > 0:
            acc.low = low if acc.low is None else min(acc.low, low)
        if close > 0:
            acc.close = close
        if acc.high and acc.low and acc.close:
            self._tape(exchange, symbol, minute, acc.high, acc.low, acc.close)
        self.dirty.add((exchange, symbol, minute))

    def _tape(self, exchange: str, symbol: str, minute: int, high: float, low: float, close: float) -> None:
        key = (exchange, symbol)
        prev = self.tape[key].get(minute)
        if prev is None:
            self.tape[key][minute] = (high, low, close)
            return
        self.tape[key][minute] = (max(prev[0], high), min(prev[1], low), close)

    def ohlc(
        self, exchange: str, symbol: str, start: float, end: float
    ) -> tuple[float, float, float, float, list[float]] | None:
        rows: list[tuple[int, tuple[float, float, float]]] = []
        for minute, bar in self.tape.get((exchange, symbol), {}).items():
            if minute < end and (minute + 60) > start and bar[2] > 0:
                rows.append((minute, bar))
        if not rows:
            return None
        rows.sort(key=lambda item: item[0])
        high = max(bar[0] for _, bar in rows)
        low = min(bar[1] for _, bar in rows)
        closes = [bar[2] for _, bar in rows]
        return high, low, closes[0], closes[-1], closes

    def range_pcts(
        self, exchange: str, symbol: str, window: int, now: float, *, days: int = 7
    ) -> list[float]:
        out: list[float] = []
        span = days * 86400
        cursor = now - span
        while cursor + window <= now:
            bar = self.ohlc(exchange, symbol, cursor, cursor + window)
            if bar is not None and bar[1] > 0:
                out.append((bar[0] - bar[1]) / bar[1] * 100.0)
            cursor += window
        return out

    def candle_closes(
        self, exchange: str, symbol: str, now: float, size: int, count: int = 2
    ) -> list[float]:
        aligned = int(now) // size * size
        closes: list[float] = []
        for i in range(count, 0, -1):
            end = aligned - (i - 1) * size
            bar = self.ohlc(exchange, symbol, end - size, end)
            if bar is None:
                return []
            closes.append(bar[3])
        return closes

    def prune(self, keep_sec: float, now: float) -> None:
        cutoff = int(now - keep_sec) // 60 * 60
        for buckets in self.data.values():
            for minute in list(buckets):
                if minute < cutoff:
                    del buckets[minute]

    def prune_tape(self, keep_sec: float, now: float) -> None:
        cutoff = int(now - keep_sec) // 60 * 60
        for bars in self.tape.values():
            for minute in list(bars):
                if minute < cutoff:
                    del bars[minute]
