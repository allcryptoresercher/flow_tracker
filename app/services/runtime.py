"""Watches, shared trade streams, minute buckets and the evaluation tick."""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import and_, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError

from app.analytics.big_trade import BigTradeDetector
from app.analytics.book import MinuteBook
from app.analytics.flow import (
    ALL_TFS,
    BUYING,
    LOUD_TFS,
    RANGE_TFS,
    RIBBON_TFS,
    SELLING,
    FlowEngine,
    NotifyBlock,
    ScopeState,
    TF_SEC,
    WatchEval,
    compute_imbalance,
    delta_notable,
    evaluate_watch,
    is_alert_tf,
)
from app.analytics.range_regime import (
    ACCUMULATION,
    CLOSE,
    EDIT as RANGE_EDIT,
    ENTER,
    EXIT_DOWN,
    EXIT_UP,
    RangeState,
    RangeView,
    accumulation_visible,
    efficiency,
    percentile,
    percentile_rank,
    step as range_step,
)
from app.analytics.series import (
    EDIT,
    FLIP,
    RENEW,
    SKIP,
    START,
    Series,
    against_price,
    expire,
    open_series,
    plan,
    price_move_pct,
    touch,
)
from app.bot.formatters import (
    format_big_trade,
    format_continue_message,
    format_deleted,
    format_delta_message,
    format_previous_series,
    format_pushover,
    format_range_exit,
    format_range_message,
    format_started,
    format_state_message,
    format_trend,
    format_watch_line,
)
from app.collectors.trade_collector import ExchangeTradeStream
from app.config import AppConfig
from app.db.models import Bucket, Event, FlowState, RangeRow, SeriesRow, Watch
from app.db.session import get_session_factory
from app.exchanges.base import NormalizedTrade
from app.exchanges.ccxt_adapter import CcxtExchangeAdapter
from app.exchanges.names import display_name, ordered_enabled
from app.exchanges.registry import create_adapter
from app.notify.publisher import AlertPublisher
from app.notify.telegram_outbox import PRIO_BIG, PRIO_COMBO
from app.utils.fmt import (
    display_tz,
    fmt_clock,
    fmt_duration,
    fmt_price_move,
    fmt_r,
    fmt_tokens,
    fmt_usd,
    fmt_z,
)
from app.utils.logging import get_logger

logger = get_logger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _ts(dt: datetime | None) -> float:
    dt = _as_utc(dt)
    return dt.timestamp() if dt else 0.0


def _from_ts(ts: float) -> datetime | None:
    if ts <= 0:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc)


@dataclass
class LiveWatch:
    id: int
    coin: str
    exchange: str
    symbol: str
    deposit: float | None
    mode: str
    pushover: bool
    timeframes: list[str]
    venues: list[dict]
    muted_until: datetime | None
    created_at: datetime
    events: dict

    @property
    def created_ts(self) -> float:
        return _ts(self.created_at)

    def pairs(self) -> list[tuple[str, str]]:
        return [(v["exchange"], v["symbol"]) for v in self.venues]

    def ex_pairs(self) -> list[tuple[str, str]]:
        return [(self.exchange, self.symbol)]

    def muted(self, now: float) -> bool:
        until = _as_utc(self.muted_until)
        return bool(until and until.timestamp() > now)


class RuntimeHub:
    def __init__(self, config: AppConfig, publisher: AlertPublisher) -> None:
        self.config = config
        self.publisher = publisher
        self.book = MinuteBook()
        self.engine = FlowEngine()
        self.big = BigTradeDetector(config, most_liquid_exchange=self.most_liquid)
        self.adapters: dict[str, CcxtExchangeAdapter] = {}
        self.streams: dict[str, ExchangeTradeStream] = {}
        self.watches: dict[int, LiveWatch] = {}
        self._lock = asyncio.Lock()
        self._tasks: list[asyncio.Task] = []
        self._liquidity: dict[str, tuple[float, str | None]] = {}
        self._stall_open: set[str] = set()
        self._last_pushover: dict[int, float] = {}
        self.series: dict[tuple[int, str], Series] = {}
        self.ranges: dict[tuple[int, str], RangeState] = {}
        self._price_ready: set[tuple[str, str]] = set()

    async def start(self) -> None:
        enabled = list(self.config.get("exchanges", "enabled", default=[]))
        for name in enabled:
            try:
                adapter = create_adapter(name)
                await adapter.load_markets()
                self.adapters[name] = adapter
            except Exception as exc:
                logger.error("Failed to init exchange %s: %s", name, exc)
        await self._restore()
        await self._sync_streams()
        self._tasks = [
            asyncio.create_task(self._flush_loop(), name="db-flush"),
            asyncio.create_task(self._eval_loop(), name="flow-eval"),
            asyncio.create_task(self._stall_loop(), name="stall-watch"),
            asyncio.create_task(self._big_flush_loop(), name="big-flush"),
        ]
        logger.info("RuntimeHub started, watches=%s adapters=%s", len(self.watches), len(self.adapters))

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._tasks.clear()
        for collector in list(self.streams.values()):
            await collector.stop()
        self.streams.clear()
        for adapter in self.adapters.values():
            await adapter.close()

    def find_venues(self, coin: str) -> list[dict]:
        coin = coin.upper().strip()
        found: list[dict] = []
        for name in ordered_enabled(list(self.adapters)):
            adapter = self.adapters.get(name)
            if adapter is None:
                continue
            symbol = adapter.resolve_symbol(coin)
            if not symbol:
                continue
            found.append(
                {"exchange": name, "symbol": symbol, "label": display_name(name)}
            )
        return found

    async def rank_venues(self, coin: str) -> list[dict]:
        found = self.find_venues(coin)
        for venue in found:
            adapter = self.adapters.get(venue["exchange"])
            volume = 0.0
            if adapter is not None:
                try:
                    volume = float(await adapter.fetch_quote_volume(venue["symbol"]) or 0.0)
                except Exception as exc:
                    logger.warning("quote volume %s %s: %s", venue["exchange"], venue["symbol"], exc)
            venue["volume"] = volume
        found.sort(key=lambda item: item["volume"], reverse=True)
        return found

    async def create_watch(
        self,
        *,
        coin: str,
        exchange: str,
        deposit: float | None,
        mode: str,
        venues: list[dict],
        events: dict | None = None,
    ) -> str:
        coin = coin.upper().strip()
        exchange = exchange.lower().strip()
        chosen = next((v for v in venues if v["exchange"] == exchange), None)
        if chosen is None:
            raise ValueError("Биржа недоступна для этой монеты")
        notify = _normalize_events(events)
        async with self._lock:
            if any(w.coin == coin and w.exchange == exchange for w in self.watches.values()):
                raise ValueError(f"{coin} на {display_name(exchange)} уже отслеживается")
            tfs = [tf for tf in self.config.default_timeframes() if tf in ALL_TFS]
            row = Watch(
                coin=coin,
                exchange=exchange,
                symbol=chosen["symbol"],
                deposit_tokens=deposit,
                mode=mode if mode in ("quiet", "full") else "quiet",
                pushover=_events_on(notify),
                timeframes=tfs,
                venues=[{"exchange": v["exchange"], "symbol": v["symbol"]} for v in venues],
                notify_events=notify,
                created_at=_utcnow(),
            )
            factory = get_session_factory()
            async with factory() as session:
                session.add(row)
                await session.commit()
                await session.refresh(row)
            live = _live_from_row(row)
            self.watches[live.id] = live
            await self._sync_streams()
        asyncio.create_task(self._backfill_prices(live.exchange, live.symbol), name="price-backfill")
        labels = [display_name(v["exchange"]) for v in live.venues]
        return format_started(
            watch_id=live.id,
            coin=live.coin,
            exchange_label=display_name(live.exchange),
            timeframes=list(live.timeframes),
            mode=live.mode,
            pushover=live.pushover,
            venues=labels,
        )

    def watches_text(self) -> str:
        lines = [
            format_watch_line(
                watch_id=watch.id,
                coin=watch.coin,
                exchange_label=display_name(watch.exchange),
                mode=watch.mode,
                pushover=watch.pushover,
                timeframes=list(watch.timeframes),
            )
            for watch in sorted(self.watches.values(), key=lambda item: item.id)
        ]
        return "\n".join(lines)

    async def status_text(self, watch_id: int) -> str:
        watch = self.watches.get(watch_id)
        if watch is None:
            raise ValueError("Наблюдение не найдено")
        now = time.time()
        label = display_name(watch.exchange)
        names: list[str] = []
        for venue in watch.venues:
            venue_label = str(venue.get("label") or display_name(str(venue["exchange"])))
            if venue_label not in names:
                names.append(venue_label)
        lines = [
            f"#{watch.id} · {watch.coin} · {label}",
            "Сводно: " + ", ".join(names) if names else "Сводно: " + label,
            self._trend_line(watch, now),
        ]
        for tf in [item for item in ALL_TFS if item in watch.timeframes]:
            window = TF_SEC[tf]
            series = self.series.get((watch.id, tf))
            if series and series.direction in (BUYING, SELLING):
                noun = "покупки" if series.direction == BUYING else "продажи"
                age = fmt_duration(max(0.0, now - series.started_at))
                head = f"{tf}: {noun} {age} · {series.signals} сигналов"
            else:
                state = self.engine.scope(watch.id, tf, "ex").state
                head = f"{tf}: {state}"
            if now < watch.created_ts + window:
                lines.append(f"{head} · прогрев")
                continue
            move = self._price_move(watch, now - window, now)
            if move:
                head = f"{head} · {move}"
            ex_delta, _, _ = self.book.sum_since(watch.ex_pairs(), now - window)
            agg_delta, _, _ = self.book.sum_since(watch.pairs(), now - window)
            lines.append(
                f"{head}\n  {label}: Δ {fmt_usd(ex_delta, signed=True)} · "
                f"сводно Δ {fmt_usd(agg_delta, signed=True)}"
            )
        added = _as_utc(watch.created_at)
        stamp = added.astimezone(display_tz(_tz())).strftime("%d.%m.%Y %H:%M") if added else ""
        life_price = self._price_move(watch, watch.created_ts, now)
        since = f"С {stamp}" if stamp else "С момента добавления"
        if life_price:
            since += f" · {life_price}"
        ex_life, agg_life = await self._flow_since(watch)
        lines.append(since)
        lines.append(
            f"{label}: Δ {fmt_usd(ex_life, signed=True)} · "
            f"сводно Δ {fmt_usd(agg_life, signed=True)}"
        )
        return "\n".join(lines)

    def _price_move(self, watch: LiveWatch, start: float, end: float) -> str | None:
        bar = self.book.ohlc(watch.exchange, watch.symbol, start, end)
        if bar is None:
            return None
        return fmt_price_move(bar[2], bar[3])

    async def _flow_since(self, watch: LiveWatch) -> tuple[float, float]:
        created = _as_utc(watch.created_at)
        pairs = watch.pairs()
        if created is None or not pairs:
            ex_delta, _, _ = self.book.sum_since(watch.ex_pairs(), watch.created_ts)
            agg_delta, _, _ = self.book.sum_since(watch.pairs(), watch.created_ts)
            return ex_delta, agg_delta
        conds = [and_(Bucket.exchange == ex, Bucket.symbol == sym) for ex, sym in pairs]
        try:
            factory = get_session_factory()
            async with factory() as session:
                rows = (
                    await session.execute(
                        select(
                            Bucket.exchange,
                            Bucket.symbol,
                            func.sum(Bucket.buy_usd),
                            func.sum(Bucket.sell_usd),
                        )
                        .where(Bucket.minute_start >= created, or_(*conds))
                        .group_by(Bucket.exchange, Bucket.symbol)
                    )
                ).all()
        except Exception:
            logger.exception("status lifetime delta failed for watch %s", watch.id)
            ex_delta, _, _ = self.book.sum_since(watch.ex_pairs(), watch.created_ts)
            agg_delta, _, _ = self.book.sum_since(watch.pairs(), watch.created_ts)
            return ex_delta, agg_delta
        ex_buy = ex_sell = agg_buy = agg_sell = 0.0
        for exchange, symbol, buy, sell in rows:
            buy_usd = float(buy or 0)
            sell_usd = float(sell or 0)
            agg_buy += buy_usd
            agg_sell += sell_usd
            if exchange == watch.exchange and symbol == watch.symbol:
                ex_buy += buy_usd
                ex_sell += sell_usd
        return ex_buy - ex_sell, agg_buy - agg_sell

    async def delete_watch(self, watch_id: int) -> str:
        async with self._lock:
            watch = self.watches.get(watch_id)
            if watch is None:
                raise ValueError("Наблюдение не найдено")
            now = time.time()
            changes = await self._count_changes(watch_id)
            delta_ex, _sold_ex, _ = self.book.sum_since(watch.ex_pairs(), watch.created_ts)
            delta_agg, sold_agg_unused, _ = self.book.sum_since(watch.pairs(), watch.created_ts)
            _ = sold_agg_unused
            realization = None
            if watch.mode == "full" and watch.deposit:
                _d, sold, _v = self.book.sum_since(watch.ex_pairs(), watch.created_ts)
                realization = sold / watch.deposit * 100.0
            text = format_deleted(
                watch_id=watch.id,
                coin=watch.coin,
                exchange_label=display_name(watch.exchange),
                worked_sec=max(0.0, now - watch.created_ts),
                changes=changes,
                delta_ex=delta_ex,
                delta_agg=delta_agg,
                realization=realization,
            )
            factory = get_session_factory()
            async with factory() as session:
                row = await session.get(Watch, watch_id)
                if row is not None:
                    await session.delete(row)
                    await session.commit()
            self.watches.pop(watch_id, None)
            self._drop_engine(watch_id)
            self._last_pushover.pop(watch_id, None)
            if not any(w.coin == watch.coin for w in self.watches.values()):
                self.big.clear_coin(watch.coin)
            await self._sync_streams()
            return text

    async def toggle_pushover(self, watch_id: int) -> str:
        async with self._lock:
            watch = self._need(watch_id)
            if not watch.pushover and not _pushover_ready():
                raise ValueError("Ключи Pushover не заданы в .env")
            watch.pushover = not watch.pushover
            await self._save(watch)
            state = "включён" if watch.pushover else "выключен"
            return f"#{watch.id}: Pushover {state}"

    async def toggle_mode(self, watch_id: int) -> str:
        async with self._lock:
            watch = self._need(watch_id)
            watch.mode = "full" if watch.mode == "quiet" else "quiet"
            await self._save(watch)
            label = "расширенный" if watch.mode == "full" else "тихий"
            return f"#{watch.id}: режим {label}"

    async def set_deposit(self, watch_id: int, deposit: float | None) -> str:
        async with self._lock:
            watch = self._need(watch_id)
            watch.deposit = deposit
            await self._save(watch)
            if deposit is None:
                return f"#{watch.id}: депозит сброшен"
            return f"#{watch.id}: депозит {fmt_tokens(deposit)} {watch.coin}"

    async def toggle_timeframe(self, watch_id: int, tf: str) -> list[str]:
        if tf not in ALL_TFS:
            raise ValueError("Неизвестный таймфрейм")
        async with self._lock:
            watch = self._need(watch_id)
            selected = [item for item in watch.timeframes if item in ALL_TFS]
            if tf in selected:
                if len(selected) == 1:
                    raise ValueError("Нужен хотя бы один таймфрейм")
                selected.remove(tf)
            else:
                selected.append(tf)
            watch.timeframes = [item for item in ALL_TFS if item in selected]
            await self._save(watch)
            return list(watch.timeframes)

    def events_of(self, watch_id: int) -> dict:
        return dict(self._need(watch_id).events)

    async def toggle_event(self, watch_id: int, name: str) -> dict:
        if name not in {"accumulation", "start_buy", "start_sell"}:
            raise ValueError("Неизвестное событие")
        async with self._lock:
            watch = self._need(watch_id)
            if not watch.events.get(name) and not _pushover_ready():
                raise ValueError("Ключи Pushover не заданы в .env")
            watch.events[name] = not bool(watch.events.get(name))
            watch.pushover = _events_on(watch.events)
            await self._save(watch)
            return dict(watch.events)

    async def toggle_event_tf(self, watch_id: int, tf: str) -> dict:
        if not is_alert_tf(tf):
            raise ValueError("Для событий доступны 5m, 15m, 1h и 4h")
        async with self._lock:
            watch = self._need(watch_id)
            selected = [item for item in watch.events.get("event_tfs") or [] if is_alert_tf(item)]
            if tf in selected:
                selected.remove(tf)
            else:
                selected.append(tf)
            watch.events["event_tfs"] = [item for item in ALL_TFS if item in selected]
            await self._save(watch)
            return dict(watch.events)

    def timeframes_of(self, watch_id: int) -> list[str]:
        return list(self._need(watch_id).timeframes)

    async def mute(self, watch_id: int, seconds: int) -> str:
        if seconds <= 0:
            raise ValueError("Укажите длительность, например 2h")
        async with self._lock:
            watch = self._need(watch_id)
            watch.muted_until = _utcnow() + timedelta(seconds=seconds)
            await self._save(watch)
            return (
                f"#{watch.id} заглушено на {fmt_duration(seconds)} "
                f"(до {fmt_clock(watch.muted_until, _tz())})"
            )

    async def on_trade(self, trade: NormalizedTrade) -> None:
        ts = trade.timestamp.timestamp() if trade.timestamp else time.time()
        self.book.add(
            trade.exchange, trade.symbol, ts, trade.side, trade.cost, trade.amount, trade.price
        )
        ids = self._full_watch_ids(trade.exchange, trade.symbol, include_muted=False)
        # Still feed the detector when every full watch is muted, so the
        # threshold window keeps filling. Alerts are addressed only to open watches.
        if ids or self._full_watch_ids(trade.exchange, trade.symbol, include_muted=True):
            alerts = await self.big.on_trade(trade, ids)
            for alert in alerts:
                await self._emit_big(alert)

    async def most_liquid(self, coin: str) -> str | None:
        coin = coin.upper()
        ttl = float(self.config.get("big", "most_liquid_cache_sec", default=60))
        now = time.time()
        cached = self._liquidity.get(coin)
        if cached and now - cached[0] < ttl:
            return cached[1]
        best: str | None = None
        best_vol = -1.0
        for exchange, symbol in self._venues_of_coin(coin):
            adapter = self.adapters.get(exchange)
            if adapter is None:
                continue
            try:
                vol = await adapter.fetch_quote_volume(symbol)
            except Exception as exc:
                logger.warning("quote volume %s %s: %s", exchange, symbol, exc)
                continue
            if vol is not None and vol > best_vol:
                best_vol = vol
                best = exchange
        self._liquidity[coin] = (now, best)
        return best

    async def evaluate(self, now: float | None = None) -> None:
        now = time.time() if now is None else now
        for watch in list(self.watches.values()):
            try:
                await self._evaluate_one(watch, now)
            except Exception:
                logger.exception("evaluate failed for watch %s", watch.id)
        try:
            await self._persist_states()
        except Exception:
            logger.exception("persist flow state failed")

    async def _evaluate_one(self, watch: LiveWatch, now: float) -> None:
        params = self.config.flow_params(watch.coin)
        cooldown = params.alert_cooldown_sec

        def stats_fn(venues, window, ts):
            return self.book.window(venues, ts - window, ts), self.book.last_trade_ts(venues)

        tick = evaluate_watch(
            self.engine,
            WatchEval(
                watch_id=watch.id,
                created_ts=watch.created_ts,
                timeframes=list(watch.timeframes),
                ex_venues=watch.ex_pairs(),
                agg_venues=watch.pairs(),
                muted=watch.muted(now),
            ),
            now,
            params,
            stats_fn,
        )
        for tf in tick.closed:
            self._close_series(watch.id, tf)
        for tf in list(watch.timeframes):
            series = self.series.get((watch.id, tf))
            if series is not None:
                expire(series, now, TF_SEC[tf])

        openers: list[tuple[str, NotifyBlock]] = []
        renews: list[NotifyBlock] = []
        edits: dict[int, list[NotifyBlock]] = defaultdict(list)
        for block in tick.alerts:
            if block.tf not in watch.timeframes:
                continue
            if block.kind in {"start_sell", "flip_sell"}:
                direction = SELLING
            elif block.kind in {"start_buy", "flip_buy"}:
                direction = BUYING
            else:
                direction = block.ex.new
            series = self.series.setdefault((watch.id, block.tf), Series())
            if series.direction is None or series.direction != direction:
                if not delta_notable(block.ex.delta_usd):
                    continue
            action = plan(series, direction, now, TF_SEC[block.tf], cooldown)
            if action == SKIP:
                continue
            if action == EDIT and series.message_id:
                edits[int(series.message_id)].append(block)
            elif action == RENEW:
                renews.append(block)
            else:
                openers.append((action, block))

        if openers:
            await self._send_openers(watch, openers, now)
        if renews:
            await self._send_renews(watch, renews, now)
        for message_id, blocks in edits.items():
            await self._edit_series(watch, message_id, blocks, now)
        await self._evaluate_ranges(watch, now)

    async def _send_openers(self, watch: LiveWatch, openers: list[tuple[str, NotifyBlock]], now: float) -> None:
        label = display_name(watch.exchange)
        last_price = self._last_price(watch)
        prev_lines: list[str] = []
        blocks: list[NotifyBlock] = []
        tfs: list[str] = []
        loud = False
        for action, block in openers:
            series = self.series[(watch.id, block.tf)]
            direction = SELLING if block.kind in {"start_sell", "flip_sell"} or block.ex.new == SELLING else BUYING
            if action == FLIP and series.direction:
                prev_lines.append(
                    format_previous_series(
                        series.direction,
                        max(0.0, now - series.started_at),
                        series.signals,
                        price_move_pct(series.start_price, last_price),
                    )
                )
            if action in {START, FLIP}:
                open_series(series, direction, now, last_price, last_price)
            else:
                touch(series, now)
                series.message_id = None
                series.message_at = now
                series.last_new_message_at = now
            blocks.append(block)
            tfs.append(block.tf)
            if direction == SELLING and block.tf in LOUD_TFS and action in {START, FLIP}:
                loud = True
            await self._maybe_pushover_direction(watch, block, direction, now)
        text = format_state_message(
            coin=watch.coin,
            exchange_label=label,
            watch_id=watch.id,
            blocks=blocks,
            trend=self._trend_line(watch, now),
            previous="\n".join(prev_lines) or None,
        )
        minute = int(now) // 60
        await self._emit(
            {
                "type": "state",
                "watch_id": watch.id,
                "text": text,
                "silent": not loud,
                "priority": PRIO_COMBO if loud else PRIO_BIG,
                "idempotency_key": f"msg:{watch.id}:{minute}:{'-'.join(tfs)}",
                "bind": {"watch_id": watch.id, "tfs": tfs, "slot": "series"},
            }
        )

    async def _send_renews(self, watch: LiveWatch, blocks: list[NotifyBlock], now: float) -> None:
        tfs: list[str] = []
        for block in blocks:
            series = self.series[(watch.id, block.tf)]
            touch(series, now)
            delta_ex, _, _ = self.book.sum_since(watch.ex_pairs(), series.started_at)
            if not delta_notable(delta_ex):
                continue
            series.message_id = None
            series.message_at = now
            series.last_new_message_at = now
            tfs.append(block.tf)
        if not tfs:
            return
        text = self._continue_text(watch, tfs, now)
        await self._emit(
            {
                "type": "state_renew",
                "watch_id": watch.id,
                "text": text,
                "silent": True,
                "priority": PRIO_BIG,
                "idempotency_key": f"renew:{watch.id}:{int(now)}:{'-'.join(tfs)}",
                "bind": {"watch_id": watch.id, "tfs": tfs, "slot": "series"},
            }
        )

    def _continue_text(self, watch: LiveWatch, tfs: list[str], now: float) -> str:
        rows = []
        for tf in tfs:
            series = self.series.get((watch.id, tf))
            if series is None or not series.direction:
                continue
            delta_ex, _, _ = self.book.sum_since(watch.ex_pairs(), series.started_at)
            delta_agg, _, _ = self.book.sum_since(watch.pairs(), series.started_at)
            last_price = self._last_price(watch)
            samples = self.book.range_pcts(watch.exchange, watch.symbol, TF_SEC[tf], now)
            rows.append(
                {
                    "tf": tf,
                    "direction": series.direction,
                    "started_at": series.started_at,
                    "now": now,
                    "signals": series.signals,
                    "delta_ex": delta_ex,
                    "delta_agg": delta_agg,
                    "start_price": series.start_price,
                    "last_price": last_price,
                    "against": against_price(
                        series.direction, series.start_price, last_price, percentile(samples, 50)
                    ),
                }
            )
        return format_continue_message(
            coin=watch.coin,
            exchange_label=display_name(watch.exchange),
            watch_id=watch.id,
            rows=rows,
            trend=self._trend_line(watch, now),
            tz_name=_tz(),
        )

    async def _edit_series(self, watch: LiveWatch, message_id: int, blocks: list[NotifyBlock], now: float) -> None:
        touched = {block.tf for block in blocks}
        for block in blocks:
            series = self.series[(watch.id, block.tf)]
            touch(series, now)
        rows = []
        for (watch_id, tf), series in self.series.items():
            if watch_id != watch.id or series.message_id != message_id or not series.direction:
                continue
            if tf not in touched and tf not in watch.timeframes:
                continue
            delta_ex, _, _ = self.book.sum_since(watch.ex_pairs(), series.started_at)
            if not delta_notable(delta_ex):
                continue
            delta_agg, _, _ = self.book.sum_since(watch.pairs(), series.started_at)
            last_price = self._last_price(watch)
            samples = self.book.range_pcts(watch.exchange, watch.symbol, TF_SEC[tf], now)
            rows.append(
                {
                    "tf": tf,
                    "direction": series.direction,
                    "started_at": series.started_at,
                    "now": now,
                    "signals": series.signals,
                    "delta_ex": delta_ex,
                    "delta_agg": delta_agg,
                    "start_price": series.start_price,
                    "last_price": last_price,
                    "against": against_price(
                        series.direction, series.start_price, last_price, percentile(samples, 50)
                    ),
                }
            )
        if not rows:
            return
        rows.sort(key=lambda row: ALL_TFS.index(row["tf"]) if row["tf"] in ALL_TFS else 99)
        text = format_continue_message(
            coin=watch.coin,
            exchange_label=display_name(watch.exchange),
            watch_id=watch.id,
            rows=rows,
            trend=self._trend_line(watch, now),
            tz_name=_tz(),
        )
        await self._emit(
            {
                "type": "state_edit",
                "watch_id": watch.id,
                "text": text,
                "silent": True,
                "priority": PRIO_BIG,
                "edit_message_id": message_id,
                "idempotency_key": f"edit:{watch.id}:{message_id}:{int(now)}",
                "bind": {"watch_id": watch.id, "tfs": [row["tf"] for row in rows], "slot": "series"},
            }
        )

    async def _evaluate_ranges(self, watch: LiveWatch, now: float) -> None:
        for tf in RANGE_TFS:
            if tf not in watch.timeframes or watch.muted(now):
                continue
            window = TF_SEC[tf]
            if now < watch.created_ts + window:
                continue
            state = self.ranges.setdefault((watch.id, tf), RangeState())
            state.windows_seen += 1
            view = self._range_view(watch, tf, now, state)
            if view is None:
                continue
            size = 300 if tf in {"15m", "1h"} else 900
            closes = self.book.candle_closes(watch.exchange, watch.symbol, now, size)
            event = range_step(state, view, now, closes)
            if event in {None, CLOSE}:
                continue
            await self._emit_range(watch, tf, state, view, event, now)

    def _range_view(self, watch: LiveWatch, tf: str, now: float, state: RangeState) -> RangeView | None:
        window = TF_SEC[tf]
        stats = self.book.window(watch.ex_pairs(), now - window, now)
        imb = compute_imbalance(stats)
        bar = self.book.ohlc(watch.exchange, watch.symbol, now - window, now)
        if bar is None or bar[1] <= 0:
            return None
        high, low, _first, last, closes = bar
        samples = self.book.range_pcts(watch.exchange, watch.symbol, window, now)
        ready = (watch.exchange, watch.symbol) in self._price_ready or state.windows_seen >= 20
        pos, neg = self._signed_parts(watch, window, now)
        return RangeView(
            r=imb.r if imb else 0.0,
            z=imb.z if imb else 0.0,
            pos_parts=pos,
            neg_parts=neg,
            range_pct=(high - low) / low * 100.0,
            p40=percentile(samples, 40),
            er=efficiency(closes),
            high=high,
            low=low,
            close=last,
            ready=ready and percentile(samples, 40) is not None,
        )

    def _signed_parts(self, watch: LiveWatch, window: int, now: float) -> tuple[int, int]:
        step = window / 4.0
        pos = neg = 0
        for index in range(4):
            start = now - window + index * step
            stats = self.book.window(watch.ex_pairs(), start, start + step)
            if stats.delta_usd > 0:
                pos += 1
            elif stats.delta_usd < 0:
                neg += 1
        return pos, neg

    async def _emit_range(
        self,
        watch: LiveWatch,
        tf: str,
        state: RangeState,
        view: RangeView,
        event: str,
        now: float,
    ) -> None:
        label = display_name(watch.exchange)
        trend = self._trend_line(watch, now)
        agg = self.engine.scope(watch.id, tf, "agg")
        samples = self.book.range_pcts(watch.exchange, watch.symbol, TF_SEC[tf], now)
        loud = False
        if event in {ENTER, RANGE_EDIT}:
            if event == ENTER:
                delta = self.book.window(watch.ex_pairs(), now - TF_SEC[tf], now).delta_usd
                agg_delta = self.book.window(watch.pairs(), now - TF_SEC[tf], now).delta_usd
            else:
                delta = self.book.sum_since(watch.ex_pairs(), state.started_at)[0]
                agg_delta = self.book.sum_since(watch.pairs(), state.started_at)[0]
            if not delta_notable(delta) or not accumulation_visible(state.kind, agg_delta):
                if event == ENTER:
                    state.kind = None
                    state.pending = None
                    state.confirm_count = 0
                    state.low = 0.0
                    state.high = 0.0
                    state.message_id = None
                return
            text = format_range_message(
                kind=state.kind or ACCUMULATION,
                coin=watch.coin,
                exchange_label=label,
                watch_id=watch.id,
                tf=tf,
                low=state.low,
                high=state.high,
                range_pct=view.range_pct,
                rank_pct=percentile_rank(samples, view.range_pct),
                r=view.r,
                z=view.z,
                delta=delta,
                parts=view.pos_parts if state.kind == ACCUMULATION else view.neg_parts,
                agg_state=agg.state,
                agg_r=agg.r,
                agg_delta=agg_delta,
                trend=trend,
            )
            if event == RANGE_EDIT:
                if not state.message_id:
                    return
                await self._emit(
                    {
                        "type": "range_edit",
                        "watch_id": watch.id,
                        "text": text,
                        "silent": True,
                        "priority": PRIO_BIG,
                        "edit_message_id": state.message_id,
                        "idempotency_key": f"redit:{watch.id}:{tf}:{int(now)}",
                        "bind": {"watch_id": watch.id, "tfs": [tf], "slot": "range"},
                    }
                )
                return
            if state.kind != ACCUMULATION and tf in LOUD_TFS:
                loud = True
            if watch.events.get("accumulation") and state.kind == ACCUMULATION:
                title, body = format_pushover(
                    coin=watch.coin,
                    watch_id=watch.id,
                    exchange_label=label,
                    event="НАКОПЛЕНИЕ",
                    tf=tf,
                    ex_delta=delta,
                    agg_delta=agg_delta,
                )
                await self._pushover(watch, title, body, now, priority=1)
        elif event in {EXIT_UP, EXIT_DOWN}:
            side = "up" if event == EXIT_UP else "down"
            delta_ex, _, _ = self.book.sum_since(watch.ex_pairs(), state.started_at)
            delta_agg, _, _ = self.book.sum_since(watch.pairs(), state.started_at)
            if not delta_notable(delta_ex):
                state.kind = None
                state.message_id = None
                return
            text = format_range_exit(
                kind=state.kind or ACCUMULATION,
                side=side,
                coin=watch.coin,
                exchange_label=label,
                watch_id=watch.id,
                tf=tf,
                low=state.low,
                high=state.high,
                held_sec=max(0.0, now - state.started_at),
                close=view.close,
                delta_ex=delta_ex,
                delta_agg=delta_agg,
                trend=trend,
            )
            loud = event == EXIT_DOWN and state.kind == ACCUMULATION and tf in LOUD_TFS
            state.kind = None
            state.message_id = None
        else:
            return
        await self._emit(
            {
                "type": "range",
                "watch_id": watch.id,
                "text": text,
                "silent": not loud,
                "priority": PRIO_COMBO if loud else PRIO_BIG,
                "idempotency_key": f"range:{watch.id}:{tf}:{event}:{int(now)}",
                "bind": {"watch_id": watch.id, "tfs": [tf], "slot": "range"},
            }
        )

    def _trend_line(self, watch: LiveWatch, now: float) -> str:
        parts: list[tuple[str, str, str, float | None]] = []
        for tf in RIBBON_TFS:
            regime = self.ranges.get((watch.id, tf))
            if regime and regime.kind:
                noun = "накопление" if regime.kind == ACCUMULATION else "распределение"
                parts.append((tf, "◆", noun, max(0.0, now - regime.started_at)))
                continue
            if tf == "24h":
                state = self.engine.scope(watch.id, tf, "ex")
                if state.state == BUYING:
                    parts.append((tf, "▲", "покупки", max(0.0, now - state.entered_at)))
                elif state.state == SELLING:
                    parts.append((tf, "▼", "продажи", max(0.0, now - state.entered_at)))
                else:
                    parts.append((tf, "▬", "", None))
                continue
            series = self.series.get((watch.id, tf))
            if series and series.direction == BUYING:
                parts.append((tf, "▲", "покупки", max(0.0, now - series.started_at)))
            elif series and series.direction == SELLING:
                parts.append((tf, "▼", "продажи", max(0.0, now - series.started_at)))
            else:
                parts.append((tf, "▬", "", None))
        return format_trend(parts)

    def _last_price(self, watch: LiveWatch) -> float:
        bar = self.book.ohlc(watch.exchange, watch.symbol, time.time() - 86400, time.time() + 60)
        return bar[3] if bar else 0.0

    def _close_series(self, watch_id: int, tf: str) -> None:
        series = self.series.get((watch_id, tf))
        if series is None:
            return
        series.direction = None
        series.message_id = None
        series.signals = 0

    async def _maybe_pushover_direction(self, watch: LiveWatch, block: NotifyBlock, direction: str, now: float) -> None:
        events = watch.events or {}
        tfs = events.get("event_tfs") or []
        if block.tf not in tfs:
            return
        if direction == SELLING and not events.get("start_sell"):
            return
        if direction == BUYING and not events.get("start_buy"):
            return
        if block.kind.startswith("continue"):
            return
        event = {
            "start_sell": "НАЧАЛО ПРОДАЖ",
            "flip_sell": "РАЗВОРОТ В ПРОДАЖИ",
            "start_buy": "НАЧАЛО ПОКУПОК",
            "flip_buy": "РАЗВОРОТ В ПОКУПКИ",
        }.get(block.kind, "НАЧАЛО ПРОДАЖ" if direction == SELLING else "НАЧАЛО ПОКУПОК")
        title, body = format_pushover(
            coin=watch.coin,
            watch_id=watch.id,
            exchange_label=display_name(watch.exchange),
            event=event,
            tf=block.tf,
            ex_delta=block.ex.delta_usd,
            agg_delta=block.agg.delta_usd,
        )
        await self._pushover(watch, title, body, now, priority=0)

    async def _pushover(self, watch: LiveWatch, title: str, body: str, now: float, *, priority: int) -> None:
        cool = float(self.config.get("flow", "pushover_cooldown_sec", default=3600))
        last = self._last_pushover.get(watch.id, 0.0)
        if now - last < cool:
            return
        self._last_pushover[watch.id] = now
        await self._emit(
            {
                "type": "pushover",
                "watch_id": watch.id,
                "title": title,
                "text": body,
                "priority": priority,
                "idempotency_key": f"po:{watch.id}:{int(now)}:{priority}",
            }
        )

    def bind_sent(self, bind: dict, message_id: int) -> None:
        slot = self.series if bind.get("slot") == "series" else self.ranges
        for tf in bind.get("tfs") or []:
            row = slot.get((int(bind["watch_id"]), tf))
            if row is None:
                continue
            if message_id:
                row.message_id = int(message_id)
                row.message_at = time.time()
            else:
                row.message_id = None

    async def _restore(self) -> None:
        factory = get_session_factory()
        async with factory() as session:
            result = await session.execute(select(Watch))
            rows = list(result.scalars().all())
            states = list((await session.execute(select(FlowState))).scalars().all())
            history = int(self.config.get("flow", "history_sec", default=90000))
            since = _utcnow() - timedelta(seconds=history)
            buckets = list(
                (
                    await session.execute(select(Bucket).where(Bucket.minute_start >= since))
                ).scalars().all()
            )
            series_rows = list((await session.execute(select(SeriesRow))).scalars().all())
            range_rows = list((await session.execute(select(RangeRow))).scalars().all())
            po = await session.execute(
                select(Event.watch_id, func.max(Event.ts))
                .where(Event.type == "pushover")
                .group_by(Event.watch_id)
            )
            for watch_id, ts in po.all():
                if watch_id is not None and ts is not None:
                    self._last_pushover[int(watch_id)] = _ts(ts)

        for row in rows:
            self.watches[row.id] = _live_from_row(row)
        for row in states:
            self.engine.load(row.watch_id, row.tf, row.scope, _scope_from_row(row))
        for row in buckets:
            self.book.load_acc(
                row.exchange,
                row.symbol,
                int(row.minute_start.timestamp()) // 60 * 60,
                buy_usd=row.buy_usd,
                sell_usd=row.sell_usd,
                sum_sq=row.sum_sq,
                trade_count=row.trade_count,
                sell_base=row.sell_base,
                high=row.high,
                low=row.low,
                close=row.close,
            )
        for row in series_rows:
            self.series[(row.watch_id, row.tf)] = Series(
                direction=row.direction,
                started_at=row.started_at,
                last_signal_at=row.last_signal_at,
                signals=row.signals,
                start_price=row.start_price,
                message_id=row.message_id,
                message_at=row.message_at,
                last_new_message_at=row.last_new_message_at,
                prev_direction=row.prev_direction,
                prev_sec=row.prev_sec,
                prev_signals=row.prev_signals,
                prev_price_pct=row.prev_price_pct,
            )
        for row in range_rows:
            self.ranges[(row.watch_id, row.tf)] = RangeState(
                kind=row.kind,
                started_at=row.started_at,
                low=row.low,
                high=row.high,
                confirm_count=row.confirm_count,
                pending=row.pending,
                message_id=row.message_id,
                message_at=row.message_at,
                windows_seen=row.windows_seen,
            )
            if row.price_ready:
                watch = self.watches.get(row.watch_id)
                if watch is not None:
                    self._price_ready.add((watch.exchange, watch.symbol))
        logger.info("Restored watches=%s buckets=%s", len(rows), len(buckets))

    async def _sync_streams(self) -> None:
        needed: dict[str, set[str]] = defaultdict(set)
        for watch in self.watches.values():
            for exchange, symbol in watch.pairs():
                needed[exchange].add(symbol)
        for exchange, symbols in needed.items():
            adapter = self.adapters.get(exchange)
            if adapter is None:
                logger.warning("No adapter for %s, %s symbols skipped", exchange, len(symbols))
                continue
            stream = self.streams.get(exchange)
            if stream is None:
                stream = ExchangeTradeStream(adapter, self.on_trade, self.config)
                stream.set_symbols(symbols)
                stream.start()
                self.streams[exchange] = stream
            else:
                stream.set_symbols(symbols)
        for exchange in list(self.streams):
            if exchange not in needed:
                await self.streams[exchange].stop()
                del self.streams[exchange]
                self._stall_open.discard(exchange)

    async def _flush_loop(self) -> None:
        interval = float(self.config.get("flush_interval_sec", default=2))
        while True:
            await asyncio.sleep(interval)
            try:
                await self._flush_buckets()
            except Exception:
                logger.exception("bucket flush failed")

    async def _flush_buckets(self) -> None:
        rows = self.book.pop_dirty()
        if rows:
            values = [
                {
                    "exchange": exchange,
                    "symbol": symbol,
                    "minute_start": datetime.fromtimestamp(minute, tz=timezone.utc),
                    "buy_usd": acc.buy_usd,
                    "sell_usd": acc.sell_usd,
                    "sum_sq": acc.sum_sq,
                    "trade_count": acc.trade_count,
                    "sell_base": acc.sell_base,
                    "high": acc.high,
                    "low": acc.low,
                    "close": acc.close,
                }
                for exchange, symbol, minute, acc in rows
            ]
            stmt = pg_insert(Bucket).values(values)
            stmt = stmt.on_conflict_do_update(
                constraint="uq_bucket",
                set_={
                    "buy_usd": stmt.excluded.buy_usd,
                    "sell_usd": stmt.excluded.sell_usd,
                    "sum_sq": stmt.excluded.sum_sq,
                    "trade_count": stmt.excluded.trade_count,
                    "sell_base": stmt.excluded.sell_base,
                    "high": stmt.excluded.high,
                    "low": stmt.excluded.low,
                    "close": stmt.excluded.close,
                },
            )
            factory = get_session_factory()
            async with factory() as session:
                await session.execute(stmt)
                await session.commit()
        keep = float(self.config.get("flow", "history_sec", default=90000))
        now = time.time()
        self.book.prune(keep, now)
        self.book.prune_tape(8 * 86400, now)

    async def _persist_states(self) -> None:
        values = []
        for (watch_id, tf, scope), st in self.engine.scopes.items():
            if watch_id not in self.watches:
                continue
            if st.last_eval_at <= 0 and st.confirm_count == 0 and st.state == "NEUTRAL":
                continue
            values.append(
                {
                    "watch_id": watch_id,
                    "tf": tf,
                    "scope": scope,
                    "state": st.state,
                    "entered_at": _from_ts(st.entered_at),
                    "r": st.r,
                    "z": st.z,
                    "confirm_count": st.confirm_count,
                    "pending_state": st.pending_state,
                    "marker_trade_ts": st.marker_trade_ts,
                    "last_eval_at": _from_ts(st.last_eval_at),
                    "last_alert_at": _from_ts(st.last_alert_at),
                    "prev_dir_state": st.prev_dir_state,
                    "prev_dir_sec": st.prev_dir_sec,
                    "delta_usd": st.delta_usd,
                    "vol_usd": st.vol_usd,
                    "trade_count": st.trade_count,
                }
            )
        factory = get_session_factory()
        async with factory() as session:
            if values:
                stmt = pg_insert(FlowState).values(values)
                excluded = stmt.excluded
                stmt = stmt.on_conflict_do_update(
                    index_elements=["watch_id", "tf", "scope"],
                    set_={
                        "state": excluded.state,
                        "entered_at": excluded.entered_at,
                        "r": excluded.r,
                        "z": excluded.z,
                        "confirm_count": excluded.confirm_count,
                        "pending_state": excluded.pending_state,
                        "marker_trade_ts": excluded.marker_trade_ts,
                        "last_eval_at": excluded.last_eval_at,
                        "last_alert_at": excluded.last_alert_at,
                        "prev_dir_state": excluded.prev_dir_state,
                        "prev_dir_sec": excluded.prev_dir_sec,
                        "delta_usd": excluded.delta_usd,
                        "vol_usd": excluded.vol_usd,
                        "trade_count": excluded.trade_count,
                    },
                )
                await session.execute(stmt)
            await self._persist_series(session)
            await session.commit()

    async def _persist_series(self, session) -> None:
        series_values = []
        for (watch_id, tf), series in self.series.items():
            if watch_id not in self.watches:
                continue
            series_values.append(
                {
                    "watch_id": watch_id,
                    "tf": tf,
                    "direction": series.direction,
                    "started_at": series.started_at,
                    "last_signal_at": series.last_signal_at,
                    "signals": series.signals,
                    "start_price": series.start_price,
                    "message_id": series.message_id,
                    "message_at": series.message_at,
                    "last_new_message_at": series.last_new_message_at,
                    "prev_direction": series.prev_direction,
                    "prev_sec": series.prev_sec,
                    "prev_signals": series.prev_signals,
                    "prev_price_pct": series.prev_price_pct,
                }
            )
        if series_values:
            stmt = pg_insert(SeriesRow).values(series_values)
            excluded = stmt.excluded
            await session.execute(
                stmt.on_conflict_do_update(
                    index_elements=["watch_id", "tf"],
                    set_={column: getattr(excluded, column) for column in series_values[0] if column not in {"watch_id", "tf"}},
                )
            )
        range_values = []
        for (watch_id, tf), state in self.ranges.items():
            if watch_id not in self.watches:
                continue
            watch = self.watches[watch_id]
            range_values.append(
                {
                    "watch_id": watch_id,
                    "tf": tf,
                    "kind": state.kind,
                    "started_at": state.started_at,
                    "low": state.low,
                    "high": state.high,
                    "confirm_count": state.confirm_count,
                    "pending": state.pending,
                    "message_id": state.message_id,
                    "message_at": state.message_at,
                    "windows_seen": state.windows_seen,
                    "price_ready": (watch.exchange, watch.symbol) in self._price_ready,
                }
            )
        if range_values:
            stmt = pg_insert(RangeRow).values(range_values)
            excluded = stmt.excluded
            await session.execute(
                stmt.on_conflict_do_update(
                    index_elements=["watch_id", "tf"],
                    set_={column: getattr(excluded, column) for column in range_values[0] if column not in {"watch_id", "tf"}},
                )
            )

    async def _eval_loop(self) -> None:
        while True:
            now = time.time()
            delay = 60.0 - (now % 60.0) + 0.2
            await asyncio.sleep(delay)
            await self.evaluate()

    async def _big_flush_loop(self) -> None:
        while True:
            await asyncio.sleep(0.5)
            try:
                for alert in self.big.flush():
                    await self._emit_big(alert)
            except Exception:
                logger.exception("big-trade flush failed")

    async def _stall_loop(self) -> None:
        while True:
            await asyncio.sleep(30)
            try:
                await self._check_stalls()
            except Exception:
                logger.exception("stall check failed")

    async def _check_stalls(self) -> None:
        stall = float(self.config.get("flow", "data_stall_sec", default=300))
        now = time.time()
        for exchange, collector in list(self.streams.items()):
            idle = now - collector.last_msg
            ids = self._watch_ids_for_exchange(exchange)
            if not ids:
                continue
            if idle >= stall and exchange not in self._stall_open:
                self._stall_open.add(exchange)
                logger.warning(
                    "no trades from %s for %s min, watches %s",
                    exchange,
                    max(1, int(idle // 60)),
                    ids,
                )
            elif idle < 30 and exchange in self._stall_open:
                self._stall_open.discard(exchange)
                logger.info("trades from %s resumed", exchange)

    async def _emit_big(self, alert: dict) -> None:
        watch = self.watches.get(int(alert["watch_id"]))
        if watch is None or watch.mode != "full":
            return
        if not delta_notable(float(alert["cost_usd"])):
            return
        text = format_big_trade(
            side=alert["side"],
            cost=alert["cost_usd"],
            symbol=alert["symbol"],
            exchange_label=display_name(alert["exchange"]),
            watch_id=watch.id,
            price=alert["price"],
            amount=alert["amount"],
            trades=alert["trades"],
            threshold=alert["threshold_usd"],
            avg=alert["avg_usd"],
            mode=alert["threshold_mode"],
            k=alert["k"],
            floor=alert["floor_usd"],
        )
        await self._emit(
            {
                "type": "big_trade",
                "watch_id": watch.id,
                "text": text,
                "silent": True,
                "priority": PRIO_BIG,
                "idempotency_key": alert["idempotency_key"],
            }
        )

    async def _emit(self, alert: dict) -> None:
        key = alert.get("idempotency_key")
        if key:
            saved = await self._insert_event(
                alert.get("watch_id"),
                str(alert.get("type") or "message"),
                key,
                {"text": alert.get("text"), "title": alert.get("title")},
            )
            if not saved:
                return
        await self.publisher.publish(alert)

    async def _insert_event(
        self,
        watch_id: int | None,
        event_type: str,
        key: str,
        payload: dict | None,
    ) -> bool:
        factory = get_session_factory()
        async with factory() as session:
            session.add(
                Event(
                    watch_id=watch_id,
                    type=event_type,
                    ts=_utcnow(),
                    payload=payload,
                    idempotency_key=key[:160],
                )
            )
            try:
                await session.commit()
                return True
            except IntegrityError:
                await session.rollback()
                return False

    async def _count_changes(self, watch_id: int) -> int:
        factory = get_session_factory()
        async with factory() as session:
            result = await session.execute(
                select(func.count())
                .select_from(Event)
                .where(Event.watch_id == watch_id, Event.type == "state_change")
            )
            return int(result.scalar_one() or 0)

    async def _save(self, watch: LiveWatch) -> None:
        factory = get_session_factory()
        async with factory() as session:
            row = await session.get(Watch, watch.id)
            if row is None:
                return
            row.mode = watch.mode
            row.pushover = watch.pushover
            row.deposit_tokens = watch.deposit
            row.timeframes = list(watch.timeframes)
            row.venues = list(watch.venues)
            row.muted_until = watch.muted_until
            row.notify_events = dict(watch.events)
            await session.commit()

    async def _backfill_prices(self, exchange: str, symbol: str) -> None:
        adapter = self.adapters.get(exchange)
        if adapter is None:
            return
        since = int((time.time() - 7 * 86400) * 1000)
        stored = 0
        try:
            while since < int(time.time() * 1000):
                candles = await adapter.fetch_ohlcv(symbol, "1m", since=since, limit=1000)
                if not candles:
                    break
                for candle in candles:
                    minute = int(candle.open_time.timestamp()) // 60 * 60
                    self.book.note_price(exchange, symbol, minute, candle.high, candle.low, candle.close)
                    stored += 1
                nxt = int(candles[-1].open_time.timestamp() * 1000) + 60_000
                if nxt <= since:
                    break
                since = nxt
                if len(candles) < 1000:
                    break
        except Exception:
            logger.exception("price backfill failed for %s %s", exchange, symbol)
            return
        if stored >= 24 * 60:
            self._price_ready.add((exchange, symbol))
            logger.info("price backfill %s %s minutes=%s", exchange, symbol, stored)

    async def delta_report(self, coin: str, start: datetime, end: datetime) -> str:
        coin = coin.upper().strip()
        if end <= start:
            return "Конец диапазона должен быть позже начала."
        start_ms = int(start.timestamp() * 1000)
        end_ms = int(end.timestamp() * 1000)
        fetched: dict[str, dict] = {}
        failed: list[str] = []
        for name in ordered_enabled(list(self.adapters)):
            adapter = self.adapters[name]
            try:
                await adapter.load_markets()
                symbol = adapter.resolve_symbol(coin)
            except Exception:
                logger.exception("delta markets failed for %s", name)
                failed.append(display_name(name))
                continue
            if not symbol:
                continue
            pack = await adapter.collect_trades(symbol, start_ms, end_ms)
            if pack.get("error") and not pack.get("trades"):
                failed.append(display_name(name))
                continue
            fetched[name] = pack
        if not fetched:
            names = ", ".join(failed) if failed else "включённые биржи"
            return (
                f"ДЕЛЬТА · {coin}\n"
                "Данные: невозможна\n"
                f"Сделки за диапазон не получены: {names}."
            )
        liquid = max(fetched, key=lambda name: fetched[name]["buy"] + fetched[name]["sell"])
        ex = fetched[liquid]
        buy = float(ex["buy"])
        sell = float(ex["sell"])
        vol = buy + sell
        agg_buy = sum(float(item["buy"]) for item in fetched.values())
        agg_sell = sum(float(item["sell"]) for item in fetched.values())
        agg_vol = agg_buy + agg_sell
        unknown = sum(int(item["unknown"]) for item in fetched.values())
        seen = sum(int(item["trades"]) + int(item["unknown"]) for item in fetched.values())
        gaps = [display_name(name) for name, item in fetched.items() if not item["covered_start"]]
        short = [display_name(name) for name, item in fetched.items() if item.get("truncated")]
        notes: list[str] = []
        if unknown and (not seen or unknown / seen > 0.01):
            notes.append("Сделок без стороны агрессора больше 1%, они в сумму не входят.")
        if gaps:
            notes.append(
                "История сделок не доходит до начала диапазона: " + ", ".join(gaps) + "."
            )
        if short:
            notes.append("Выгрузка оборвана лимитом страниц: " + ", ".join(short) + ".")
        if failed:
            notes.append("Не ответили: " + ", ".join(failed) + ".")
        full = not notes
        if full:
            quality = "полные, покрытие 100%"
            note = "Сделки выгружены с бирж. Исключённых сделок без стороны агрессора не больше 1%."
        else:
            quality = "неполные"
            note = " ".join(notes) + " В сумму входят только полученные сделки."
        tz_name = _tz()
        return format_delta_message(
            coin=coin,
            exchange_label=display_name(liquid),
            watch_id=None,
            start_txt=start.astimezone(display_tz(tz_name)).strftime("%d.%m %H:%M"),
            end_txt=end.astimezone(display_tz(tz_name)).strftime("%d.%m %H:%M"),
            tz_name=tz_name,
            step_txt="источник: биржи",
            quality=quality,
            note=note,
            ex_delta=buy - sell,
            ex_buy=buy,
            ex_sell=sell,
            ex_vol=vol,
            ex_r=((buy - sell) / vol) if vol else 0.0,
            ex_trades=int(ex["trades"]),
            agg_delta=agg_buy - agg_sell,
            agg_vol=agg_vol,
            agg_r=((agg_buy - agg_sell) / agg_vol) if agg_vol else 0.0,
            agg_names=", ".join(display_name(name) for name in sorted(fetched)),
            price_from=ex["first_price"],
            price_to=ex["last_price"],
            price_low=ex["low"],
            price_high=ex["high"],
        )

    def _need(self, watch_id: int) -> LiveWatch:
        watch = self.watches.get(watch_id)
        if watch is None:
            raise ValueError("Наблюдение не найдено")
        return watch

    def _drop_engine(self, watch_id: int) -> None:
        for key in list(self.engine.scopes):
            if key[0] == watch_id:
                self.engine.scopes.pop(key, None)
        for key in list(self.series):
            if key[0] == watch_id:
                self.series.pop(key, None)
        for key in list(self.ranges):
            if key[0] == watch_id:
                self.ranges.pop(key, None)

    def _full_watch_ids(self, exchange: str, symbol: str, *, include_muted: bool) -> list[int]:
        now = time.time()
        ids: list[int] = []
        for watch in self.watches.values():
            if watch.mode != "full":
                continue
            if not include_muted and watch.muted(now):
                continue
            if any(v["exchange"] == exchange and v["symbol"] == symbol for v in watch.venues):
                ids.append(watch.id)
        return ids

    def _watch_ids_for_exchange(self, exchange: str) -> list[int]:
        return [
            w.id
            for w in self.watches.values()
            if any(v["exchange"] == exchange for v in w.venues)
        ]

    def _venues_of_coin(self, coin: str) -> list[tuple[str, str]]:
        seen: set[tuple[str, str]] = set()
        out: list[tuple[str, str]] = []
        for watch in self.watches.values():
            if watch.coin != coin:
                continue
            for pair in watch.pairs():
                if pair not in seen:
                    seen.add(pair)
                    out.append(pair)
        return out


def _live_from_row(row: Watch) -> LiveWatch:
    events = _normalize_events(row.notify_events)
    if row.notify_events is None and row.pushover:
        events["start_sell"] = True
    return LiveWatch(
        id=row.id,
        coin=row.coin,
        exchange=row.exchange,
        symbol=row.symbol,
        deposit=row.deposit_tokens,
        mode=row.mode,
        pushover=_events_on(events),
        timeframes=list(row.timeframes or []),
        venues=list(row.venues or []),
        muted_until=row.muted_until,
        created_at=_as_utc(row.created_at) or _utcnow(),
        events=events,
    )


def _normalize_events(raw: dict | None) -> dict:
    data = raw or {}
    tfs = [tf for tf in data.get("event_tfs") or ["1h", "4h"] if tf in {"5m", "15m", "1h", "4h"}]
    return {
        "accumulation": bool(data.get("accumulation", True)),
        "start_buy": bool(data.get("start_buy", False)),
        "start_sell": bool(data.get("start_sell", False)),
        "event_tfs": tfs or ["1h", "4h"],
    }


def _events_on(events: dict) -> bool:
    return bool(events.get("accumulation") or events.get("start_buy") or events.get("start_sell"))


def _scope_from_row(row: FlowState) -> ScopeState:
    return ScopeState(
        state=row.state,
        entered_at=_ts(row.entered_at),
        r=row.r,
        z=row.z,
        delta_usd=row.delta_usd,
        vol_usd=row.vol_usd,
        trade_count=row.trade_count,
        confirm_count=row.confirm_count,
        pending_state=row.pending_state,
        marker_trade_ts=row.marker_trade_ts,
        last_eval_at=_ts(row.last_eval_at),
        last_alert_at=_ts(row.last_alert_at),
        prev_dir_state=row.prev_dir_state,
        prev_dir_sec=row.prev_dir_sec,
    )


def _tz() -> str:
    try:
        from app.config import get_settings

        return get_settings().tz
    except Exception:
        return "Europe/Vienna"


def _pushover_ready() -> bool:
    try:
        from app.config import get_settings

        return get_settings().pushover_configured
    except Exception:
        return False
