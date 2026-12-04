"""Telegram texts. One event is one message, kept short on purpose."""

from __future__ import annotations

from datetime import datetime

from app.analytics.flow import (
    BUYING,
    SELLING,
    NotifyBlock,
    ScopeSnap,
    primary_kind,
)
from app.utils.fmt import (
    display_tz,
    fmt_duration,
    fmt_pct,
    fmt_price,
    fmt_r,
    fmt_tokens,
    fmt_usd,
    fmt_z,
    plural_trades,
)

_TITLES = {
    "start_sell": "НАЧАЛО ПРОДАЖ",
    "flip_sell": "РАЗВОРОТ: ПРОДАЖИ",
    "start_buy": "НАЧАЛО ПОКУПОК",
    "flip_buy": "РАЗВОРОТ: ПОКУПКИ",
}
_EMOJI = {
    "start_sell": "🔴",
    "flip_sell": "🔴",
    "start_buy": "🟢",
    "flip_buy": "🟢",
}
_DIR_NOUN = {BUYING: "покупки", SELLING: "продажи"}


def _diverged(block: NotifyBlock) -> bool:
    pair = {block.ex.new, block.agg.new}
    return pair == {BUYING, SELLING}


def _flow_line(label: str, snap: ScopeSnap, *, with_trades: bool) -> str:
    parts = [
        f"r = {fmt_r(snap.r)}",
        f"z = {fmt_z(snap.z)}",
        f"Δ {fmt_usd(snap.delta_usd, signed=True)}",
        f"V {fmt_usd(snap.vol_usd)}",
    ]
    if with_trades:
        parts.append(plural_trades(snap.trades))
    return f"  {label}: " + " · ".join(parts)


def _arrow(snap: ScopeSnap) -> str:
    if snap.changed and snap.old != snap.new:
        text = f"{snap.old} → {snap.new}"
        if snap.old in (BUYING, SELLING) and snap.new in (BUYING, SELLING):
            noun = _DIR_NOUN.get(snap.old, "")
            if noun and snap.held_sec > 0:
                text += f" ({noun} шли {fmt_duration(snap.held_sec)})"
        return text
    return snap.new


def _divergence_sentence(ex_state: str, agg_state: str) -> str:
    if ex_state == SELLING and agg_state == BUYING:
        return "Продают на бирже наблюдения, рынок в целом покупает."
    if ex_state == BUYING and agg_state == SELLING:
        return "Покупают на бирже наблюдения, рынок в целом продаёт."
    return ""


def format_state_message(
    *,
    coin: str,
    exchange_label: str,
    watch_id: int,
    blocks: list[NotifyBlock],
    deposit_line: str | None = None,
    big_line: str | None = None,
    trend: str | None = None,
    previous: str | None = None,
) -> str:
    kind = primary_kind(blocks) or "start_sell"
    diverged = any(_diverged(b) for b in blocks)
    emoji = "🟠" if diverged else _EMOJI[kind]
    title = _TITLES[kind]
    head = f"{emoji} {title} · {coin} · {exchange_label} · #{watch_id}"
    if diverged:
        head += " · РАСХОЖДЕНИЕ"
    lines = [head, ""]
    if previous:
        lines.append(previous)

    for block in blocks:
        if _diverged(block):
            lines.append(f"ТФ {block.tf}:")
            lines.append(
                f"  {exchange_label} (наблюдение): {_arrow(block.ex)} · "
                f"r = {fmt_r(block.ex.r)} · z = {fmt_z(block.ex.z)} · "
                f"Δ {fmt_usd(block.ex.delta_usd, signed=True)}"
            )
            lines.append(
                f"  Сводно:             {_arrow(block.agg)} · "
                f"r = {fmt_r(block.agg.r)} · "
                f"Δ {fmt_usd(block.agg.delta_usd, signed=True)}"
            )
            sentence = _divergence_sentence(block.ex.new, block.agg.new)
            if sentence:
                lines.append(sentence)
        else:
            driver = block.ex if block.ex.changed else block.agg
            lines.append(f"ТФ {block.tf}: {_arrow(driver)}")
            lines.append(_flow_line(exchange_label, block.ex, with_trades=True))
            lines.append(_flow_line("Сводно", block.agg, with_trades=True))

    if trend:
        lines.append(trend)
    if deposit_line:
        lines.append(deposit_line)
    if big_line:
        lines.append(big_line)
    return "\n".join(lines).rstrip()


def format_deposit_line(
    *,
    deposit: float,
    sold: float,
    coin: str,
    exchange_label: str,
) -> str:
    pct = (sold / deposit * 100.0) if deposit else 0.0
    return (
        f"Депозит: {fmt_tokens(deposit)} {coin} · "
        f"продано на {exchange_label} с момента добавления: "
        f"{fmt_tokens(sold)} {coin} ({fmt_pct(pct)}, оценка)"
    )


def format_big_summary(summary: dict[str, float]) -> str | None:
    sell_n = int(summary.get("sell_n", 0))
    buy_n = int(summary.get("buy_n", 0))
    if sell_n == 0 and buy_n == 0:
        return None
    return (
        f"Крупные за 30 мин: {sell_n} sell на {fmt_usd(summary.get('sell_usd', 0))} · "
        f"{buy_n} buy на {fmt_usd(summary.get('buy_usd', 0))}"
    )


def format_big_trade(
    *,
    side: str,
    cost: float,
    symbol: str,
    exchange_label: str,
    watch_id: int,
    price: float,
    amount: float,
    trades: int,
    threshold: float,
    avg: float,
    mode: str,
    k: float,
    floor: float,
) -> str:
    emoji = "🔴" if side == "sell" else "🟢"
    side_txt = "SELL" if side == "sell" else "BUY"
    if mode == "abs":
        how = "задано"
    elif mode == "floor":
        how = f"пол {fmt_usd(floor)}, сделок меньше 10"
    else:
        how = f"среднее {fmt_usd(avg)} × {k:g}"
    return (
        f"{emoji} {side_txt} {fmt_usd(cost)} · {symbol} · {exchange_label} · #{watch_id}\n"
        f"Цена {fmt_price(price)} · {fmt_tokens(amount)} {symbol.split('/')[0]} · "
        f"склеено {plural_trades(trades)} за 1.5 с\n"
        f"Порог: {fmt_usd(threshold)} ({how})"
    )


def format_pushover(coin: str, exchange_label: str, block: NotifyBlock) -> tuple[str, str]:
    snap = block.ex if block.ex.changed and block.ex.new == "SELLING" else block.agg
    title = f"{coin} · {exchange_label} · НАЧАЛО ПРОДАЖ"
    text = (
        f"{block.tf} {snap.old} → {snap.new} · r {fmt_r(snap.r)} · "
        f"Δ {fmt_usd(block.ex.delta_usd, signed=True)} "
        f"(сводно {fmt_usd(block.agg.delta_usd, signed=True)})"
    )
    return title, text


def format_started(
    *,
    watch_id: int,
    coin: str,
    exchange_label: str,
    timeframes: list[str],
    mode: str,
    pushover: bool,
    venues: list[str],
) -> str:
    mode_txt = "расширенный" if mode == "full" else "тихий"
    po = "вкл" if pushover else "выкл"
    tfs = " ".join(timeframes)
    lines = [
        f"▶ Наблюдение #{watch_id} запущено · {coin} · {exchange_label} · "
        f"ТФ {tfs} · режим {mode_txt} · Pushover {po}"
    ]
    if venues:
        lines.append("Сводно: " + ", ".join(venues))
    return "\n".join(lines)


def format_deleted(
    *,
    watch_id: int,
    coin: str,
    exchange_label: str,
    worked_sec: float,
    changes: int,
    delta_ex: float,
    delta_agg: float,
    realization: float | None,
) -> str:
    lines = [
        f"⏹ НАБЛЮДЕНИЕ #{watch_id} УДАЛЕНО · {coin} · {exchange_label}",
        f"Работало {fmt_duration(worked_sec)} · смен состояния: {changes}",
        f"Дельта с момента добавления: {exchange_label} {fmt_usd(delta_ex, signed=True)} · "
        f"сводно {fmt_usd(delta_agg, signed=True)}",
    ]
    if realization is not None:
        lines.append(f"Реализация (оценка): {fmt_pct(realization)} депозита")
    return "\n".join(lines)


def format_stall(watch_ids: list[int], exchange_label: str, minutes: int) -> str:
    ids = " ".join(f"#{i}" for i in watch_ids)
    return f"⚠ {ids}: нет данных {exchange_label} {minutes} мин, состояние не обновляется"


def format_restored(watch_ids: list[int], exchange_label: str) -> str:
    ids = " ".join(f"#{i}" for i in watch_ids)
    return f"✅ {ids}: данные {exchange_label} восстановлены"


def format_watch_card(
    *,
    watch_id: int,
    coin: str,
    exchange_label: str,
    mode: str,
    pushover: bool,
    timeframes: list[str],
    lines: list[str],
    muted_txt: str | None = None,
) -> str:
    mode_txt = "расширенный" if mode == "full" else "тихий"
    po = "вкл" if pushover else "выкл"
    head = (
        f"#{watch_id} · {coin} · {exchange_label} · {mode_txt} · Pushover {po}\n"
        f"ТФ {' '.join(timeframes)}"
    )
    if muted_txt:
        head += f" · {muted_txt}"
    body = "\n".join(lines)
    return f"{head}\n{body}" if body else head


def format_status(
    *,
    watch_id: int,
    coin: str,
    exchange_label: str,
    mode: str,
    pushover: bool,
    timeframes: list[str],
    lines: list[str],
    last_txt: str,
    venues: list[str],
    realization: str | None,
    muted_txt: str | None = None,
) -> str:
    card = format_watch_card(
        watch_id=watch_id,
        coin=coin,
        exchange_label=exchange_label,
        mode=mode,
        pushover=pushover,
        timeframes=timeframes,
        lines=lines,
        muted_txt=muted_txt,
    )
    extra = [f"Последняя сделка: {last_txt}"]
    if venues:
        extra.append("Сводно: " + ", ".join(venues))
    if realization:
        extra.append(realization)
    return card + "\n" + "\n".join(extra)


HELP = """\
Flow Tracker следит за спотовым потоком и пишет, когда начинается серия покупок или продаж.

/track — монета, депозит и биржа наблюдения
/watches — все наблюдения одним сообщением
/status — состояние тренда по таймфреймам
/edit — таймфреймы, режим, Pushover и удаление
/delta — дельта за интервал, сделки запрашиваются у бирж напрямую
/help — эта справка

По умолчанию включены 15m, 1h, 4h, 12h и 24h. Таймфрейм 5m включается в /edit.

Первый сигнал серии приходит полным сообщением. Повтор той же серии правит это сообщение без звука. Новая серия начинается после паузы длиннее восьми окон или после разворота.

Тихий режим смотрит смену потока, накопление и распределение. Расширенный добавляет крупные сделки и, если задан депозит, оценку реализации.

Дельта считает только агрессивные сделки. Продажа лимитным ордером проявляется с задержкой.\
"""


def _signed_pct(value: float) -> str:
    sign = "+" if value > 0 else "−" if value < 0 else ""
    near_int = abs(value - round(value)) < 0.05
    body = f"{abs(value):.0f}" if abs(value) >= 10 or near_int else f"{abs(value):.1f}"
    return f"{sign}{body}%"


def format_trend(parts: list[tuple[str, str, str, float | None]]) -> str:
    bits: list[str] = []
    for tf, mark, noun, age in parts:
        if mark == "▬":
            bits.append(f"{tf} ▬")
        else:
            bits.append(f"{tf} {mark} {noun} {fmt_duration(age or 0)}")
    return "Тренд: " + " · ".join(bits)


def format_previous_series(direction: str, seconds: float, signals: int, price_pct: float | None) -> str:
    noun = "покупки" if direction == BUYING else "продажи"
    tail = f" · цена {_signed_pct(price_pct)}" if price_pct is not None else ""
    return f"Прошлая серия: {noun} {fmt_duration(seconds)} · {signals} сигналов{tail}"


def format_continue_message(
    *,
    coin: str,
    exchange_label: str,
    watch_id: int,
    rows: list[dict],
    trend: str | None,
    tz_name: str,
) -> str:
    direction = rows[0]["direction"]
    emoji = "🟢" if direction == BUYING else "🔴"
    verb = "ПОКУПКИ ПРОДОЛЖАЮТСЯ" if direction == BUYING else "ПРОДАЖИ ПРОДОЛЖАЮТСЯ"
    tfs = " ".join(str(row["tf"]) for row in rows)
    lines = [f"{emoji} {verb} · {coin} · {exchange_label} · #{watch_id} · {tfs}"]
    for row in rows:
        started = datetime.fromtimestamp(row["started_at"], tz=display_tz(tz_name))
        stamp = started.strftime("%d.%m %H:%M")
        age = fmt_duration(max(0.0, row["now"] - row["started_at"]))
        label = f"Серия {row['tf']}" if len(rows) > 1 else "Серия"
        lines.append(f"{label} с {stamp} · {age} · {row['signals']} сигналов")
        lines.append(
            f"Δ серии: {exchange_label} {fmt_usd(row['delta_ex'], signed=True)} · "
            f"сводно {fmt_usd(row['delta_agg'], signed=True)}"
        )
        start_px = float(row.get("start_price") or 0)
        last_px = float(row.get("last_price") or 0)
        if start_px > 0 and last_px > 0:
            move = (last_px - start_px) / start_px * 100.0
            price = f"Цена за серию: {fmt_price(start_px)} → {fmt_price(last_px)} ({_signed_pct(move)})"
            if row.get("against"):
                warn = "ПОКУПКИ ПРОТИВ ЦЕНЫ" if direction == BUYING else "ПРОДАЖИ ПРОТИВ ЦЕНЫ"
                price += f" · ⚠ {warn}"
            lines.append(price)
    if trend:
        lines.append(trend)
    return "\n".join(lines)


def format_range_message(
    *,
    kind: str,
    coin: str,
    exchange_label: str,
    watch_id: int,
    tf: str,
    low: float,
    high: float,
    range_pct: float,
    rank_pct: float | None,
    r: float,
    z: float,
    delta: float,
    parts: int,
    agg_state: str,
    agg_r: float,
    agg_delta: float,
    trend: str | None,
) -> str:
    if kind == "distribution":
        emoji, title, verb, part_word = "🟧", "РАСПРЕДЕЛЕНИЕ", "Продают", "продажи"
    else:
        emoji, title, verb, part_word = "🟦", "НАКОПЛЕНИЕ", "Покупают", "покупки"
    rank = f", в нижних {rank_pct:.0f}% за 7 суток" if rank_pct is not None else ""
    lines = [
        f"{emoji} {title} · {coin} · {exchange_label} · #{watch_id} · {tf}",
        f"{verb} в узком диапазоне: {fmt_price(low)} – {fmt_price(high)} ({range_pct:.1f}%{rank})",
        (
            f"Поток {tf}: r = {fmt_r(r)} · z = {fmt_z(z)} · Δ {fmt_usd(delta, signed=True)} · "
            f"{part_word} в {parts} из 4 подокон"
        ),
        f"Сводно: {agg_state} · r = {fmt_r(agg_r)} · Δ {fmt_usd(agg_delta, signed=True)}",
    ]
    if trend:
        lines.append(trend)
    return "\n".join(lines)


def format_range_exit(
    *,
    kind: str,
    side: str,
    coin: str,
    exchange_label: str,
    watch_id: int,
    tf: str,
    low: float,
    high: float,
    held_sec: float,
    close: float,
    delta_ex: float,
    delta_agg: float,
    trend: str | None,
) -> str:
    up = side == "up"
    if kind == "distribution":
        title = "ВЫХОД ВВЕРХ ИЗ РАСПРЕДЕЛЕНИЯ" if up else "ВЫХОД ВНИЗ ИЗ РАСПРЕДЕЛЕНИЯ"
        noun = "Распределение"
    else:
        title = "ВЫХОД ВВЕРХ ИЗ НАКОПЛЕНИЯ" if up else "ВЫХОД ВНИЗ ИЗ НАКОПЛЕНИЯ"
        noun = "Накопление"
    edge = high if up else low
    extra = ((close - edge) / edge * 100.0) if edge else 0.0
    where = "выше" if up else "ниже"
    edge_word = "над границей" if up else "под границей"
    lines = [
        f"{'⬆' if up else '⬇'} {title} · {coin} · {exchange_label} · #{watch_id} · {tf}",
        f"{noun} длилось {fmt_duration(held_sec)} в диапазоне {fmt_price(low)} – {fmt_price(high)}",
        f"Цена закрылась {where}: {fmt_price(close)} ({_signed_pct(extra)} {edge_word})",
        (
            f"Δ за время: {exchange_label} {fmt_usd(delta_ex, signed=True)} · "
            f"сводно {fmt_usd(delta_agg, signed=True)}"
        ),
    ]
    if trend:
        lines.append(trend)
    return "\n".join(lines)


def format_watch_line(
    *,
    watch_id: int,
    coin: str,
    exchange_label: str,
    mode: str,
    pushover: bool,
    timeframes: list[str],
) -> str:
    mode_txt = "расширенный" if mode == "full" else "тихий"
    po = "Pushover вкл" if pushover else "Pushover выкл"
    return f"#{watch_id} · {coin} · {exchange_label} · {mode_txt} · {po} ТФ {' '.join(timeframes)}"


def format_delta_message(
    *,
    coin: str,
    exchange_label: str,
    watch_id: int | None,
    start_txt: str,
    end_txt: str,
    tz_name: str,
    step_txt: str,
    quality: str,
    note: str,
    ex_delta: float,
    ex_buy: float,
    ex_sell: float,
    ex_vol: float,
    ex_r: float,
    ex_trades: int,
    agg_delta: float,
    agg_vol: float,
    agg_r: float,
    agg_names: str,
    price_from: float | None,
    price_to: float | None,
    price_low: float | None,
    price_high: float | None,
) -> str:
    ident = f" · #{watch_id}" if watch_id is not None else ""
    lines = [
        f"ДЕЛЬТА · {coin} · {exchange_label}{ident}",
        f"Диапазон: {start_txt} — {end_txt} ({tz_name}) · {step_txt}",
        f"Данные: {quality}",
        note,
        (
            f"{exchange_label}: Δ {fmt_usd(ex_delta, signed=True)} · buy {fmt_usd(ex_buy)} · "
            f"sell {fmt_usd(ex_sell)} · V {fmt_usd(ex_vol)} · r = {fmt_r(ex_r)} · {plural_trades(ex_trades)}"
        ),
        (
            f"Сводно:  Δ {fmt_usd(agg_delta, signed=True)} · V {fmt_usd(agg_vol)} · "
            f"r = {fmt_r(agg_r)} ({agg_names})"
        ),
    ]
    if price_from and price_to and price_low and price_high:
        move = (price_to - price_from) / price_from * 100.0
        lines.append(
            f"Цена: {fmt_price(price_from)} → {fmt_price(price_to)} ({_signed_pct(move)}) · "
            f"low {fmt_price(price_low)} · high {fmt_price(price_high)}"
        )
    return "\n".join(lines)
