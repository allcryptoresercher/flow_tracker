from __future__ import annotations

from datetime import datetime

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.types import BotCommand, CallbackQuery, Message, TelegramObject

from app.bot.formatters import HELP
from app.bot.keyboards import edit_kb, events_kb, exchanges_kb, options_kb, tf_kb
from app.bot.states import PickSG, TrackSG
from app.config import get_settings
from app.exchanges.names import display_name
from app.notify.pushover import send_pushover
from app.notify.telegram_outbox import get_outbox
from app.utils.fmt import display_tz, parse_track_input
from app.utils.logging import get_logger

logger = get_logger(__name__)

router = Router()
_hub = None

TRACK_PROMPT = (
    "Введите тикер монеты, например SOL и объем депозита в формате 15к или 15кк или 15ккк"
)


def set_hub(hub) -> None:
    global _hub
    _hub = hub


def get_hub():
    if _hub is None:
        raise RuntimeError("Runtime hub is not ready")
    return _hub


class AllowMiddleware(BaseMiddleware):
    async def __call__(self, handler, event: TelegramObject, data: dict):
        settings = get_settings()
        chat = getattr(event, "chat", None)
        if chat is None:
            message = getattr(event, "message", None)
            chat = getattr(message, "chat", None)
        if chat is None or chat.id != settings.allowed_chat_id:
            if isinstance(event, CallbackQuery):
                await event.answer()
            return None
        return await handler(event, data)


def create_dispatcher() -> Dispatcher:
    dp = Dispatcher()
    dp.message.middleware(AllowMiddleware())
    dp.callback_query.middleware(AllowMiddleware())
    dp.include_router(router)
    return dp


async def setup_bot_commands(bot: Bot) -> None:
    await bot.set_my_commands(
        [
            BotCommand(command="track", description="Добавить наблюдение"),
            BotCommand(command="watches", description="Список наблюдений"),
            BotCommand(command="status", description="Состояние наблюдения"),
            BotCommand(command="edit", description="Изменить наблюдение"),
            BotCommand(command="delta", description="Дельта за интервал"),
            BotCommand(command="help", description="Справка"),
        ]
    )


async def deliver(bot: Bot, chat_id: int, alert: dict) -> None:
    if alert.get("type") == "pushover":
        await send_pushover(
            alert.get("title") or "",
            alert.get("text") or "",
            priority=int(alert.get("priority", 0)),
        )
        return
    text = alert.get("text") or ""
    if not text:
        return
    bind = alert.get("bind")

    async def _on_sent(message_id: int) -> None:
        if bind:
            get_hub().bind_sent(bind, message_id)

    await get_outbox().send(
        bot,
        chat_id,
        text,
        priority=int(alert.get("priority", 1)),
        disable_notification=bool(alert.get("silent", True)),
        drop_if_blocked=False,
        edit_message_id=alert.get("edit_message_id"),
        on_sent=_on_sent if bind else None,
    )


def _default_events() -> dict:
    return {
        "accumulation": True,
        "start_buy": False,
        "start_sell": False,
        "event_tfs": ["1h", "4h"],
    }


def _options_text(data: dict) -> str:
    dep = data.get("deposit")
    dep_txt = "не задан" if not dep else _fmt_deposit(float(dep))
    label = display_name(str(data.get("exchange") or ""))
    return (
        f"{data.get('coin')} · {label}\n"
        f"Депозит: {dep_txt}\n"
        "Pushover — алерт на устройство при начале продаж.\n"
        "Тихий режим следит за сменой потока. Расширенный добавляет крупные сделки и реализацию. События"
    )


def _fmt_deposit(value: float) -> str:
    if value >= 1_000_000_000 and value % 1_000_000_000 == 0:
        return f"{int(value / 1_000_000_000)}ккк"
    if value >= 1_000_000 and value % 1_000_000 == 0:
        return f"{int(value / 1_000_000)}кк"
    if value >= 1_000 and value % 1_000 == 0:
        return f"{int(value / 1_000)}к"
    return str(int(value) if value == int(value) else value)


def _parse_when(day: str, clock: str, tz_name: str) -> datetime:
    tz = display_tz(tz_name)
    now = datetime.now(tz)
    parsed = datetime.strptime(f"{day}.{now.year} {clock}", "%d.%m.%Y %H:%M").replace(tzinfo=tz)
    return parsed


def _parse_delta(text: str, tz_name: str) -> tuple[str, datetime, datetime]:
    parts = text.replace("  ", " ").split()
    if len(parts) != 5:
        raise ValueError("Формат: SOL 01.12 20:00 02.12 08:00")
    coin, day1, time1, day2, time2 = parts
    start = _parse_when(day1, time1, tz_name)
    end = _parse_when(day2, time2, tz_name)
    if end <= start:
        end = end.replace(year=end.year + 1)
    return coin.upper(), start, end


@router.message(Command("start"))
@router.message(Command("help"))
async def cmd_help(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer(HELP)


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer("Диалог отменён.")


@router.message(Command("track"))
async def cmd_track(message: Message, state: FSMContext) -> None:
    await state.clear()
    await state.set_state(TrackSG.coin)
    await message.answer(TRACK_PROMPT)


@router.message(TrackSG.coin, F.text)
async def on_coin(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip()
    if not raw or raw.startswith("/"):
        return
    try:
        coin, deposit = parse_track_input(raw)
    except ValueError:
        await message.answer(TRACK_PROMPT)
        return
    venues = await get_hub().rank_venues(coin)
    if not venues:
        await message.answer("Спотовая пара не найдена на включённых биржах. Другой тикер?")
        return
    await state.update_data(coin=coin, venues=venues, deposit=deposit, mode="quiet", events=_default_events())
    await state.set_state(TrackSG.exchange)
    names = ", ".join(v["label"] for v in venues)
    await message.answer(
        f"{coin}: выберите биржу наблюдения\nОстальные пойдут в сводный поток: {names}",
        reply_markup=exchanges_kb(venues),
    )


@router.callback_query(F.data == "tr:cancel")
async def cb_cancel(query: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await query.answer()
    if query.message:
        await query.message.answer("Диалог отменён.")


@router.callback_query(TrackSG.exchange, F.data.startswith("tr:ex:"))
async def cb_exchange(query: CallbackQuery, state: FSMContext) -> None:
    exchange = (query.data or "").split(":", 2)[2]
    data = await state.get_data()
    venues = data.get("venues") or []
    if not any(v["exchange"] == exchange for v in venues):
        await query.answer("Биржа не из списка", show_alert=True)
        return
    await state.update_data(exchange=exchange)
    await state.set_state(TrackSG.options)
    await query.answer()
    data = await state.get_data()
    if query.message:
        await query.message.answer(_options_text(data), reply_markup=options_kb(data.get("mode") or "quiet"))


@router.callback_query(TrackSG.options, F.data == "tr:mode")
async def cb_mode(query: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    mode = "full" if data.get("mode") != "full" else "quiet"
    await state.update_data(mode=mode)
    await query.answer()
    if query.message:
        await query.message.edit_reply_markup(reply_markup=options_kb(mode))


@router.callback_query(TrackSG.options, F.data == "tr:events")
async def cb_track_events(query: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(TrackSG.events)
    data = await state.get_data()
    await query.answer()
    if query.message:
        await query.message.answer(
            "Pushover по событиям. Накопление включено по умолчанию и приходит с высоким приоритетом. "
            "Начало покупок и продаж включается здесь и только на отмеченных таймфреймах.",
            reply_markup=events_kb(data.get("events") or _default_events(), prefix="tr"),
        )


@router.callback_query(TrackSG.events, F.data.startswith("tr:ev:"))
async def cb_track_event_toggle(query: CallbackQuery, state: FSMContext) -> None:
    name = (query.data or "").split(":")[2]
    data = await state.get_data()
    events = dict(data.get("events") or _default_events())
    events[name] = not bool(events.get(name))
    await state.update_data(events=events)
    await query.answer()
    if query.message:
        await query.message.edit_reply_markup(reply_markup=events_kb(events, prefix="tr"))


@router.callback_query(TrackSG.events, F.data.startswith("tr:tf:"))
async def cb_track_event_tf(query: CallbackQuery, state: FSMContext) -> None:
    tf = (query.data or "").split(":")[2]
    data = await state.get_data()
    events = dict(data.get("events") or _default_events())
    selected = list(events.get("event_tfs") or [])
    if tf in selected:
        selected.remove(tf)
    else:
        selected.append(tf)
    events["event_tfs"] = selected
    await state.update_data(events=events)
    await query.answer()
    if query.message:
        await query.message.edit_reply_markup(reply_markup=events_kb(events, prefix="tr"))


@router.callback_query(TrackSG.events, F.data == "tr:back")
async def cb_track_back(query: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(TrackSG.options)
    data = await state.get_data()
    await query.answer()
    if query.message:
        await query.message.answer(_options_text(data), reply_markup=options_kb(data.get("mode") or "quiet"))


@router.callback_query(TrackSG.options, F.data == "tr:go")
async def cb_go(query: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    await query.answer()
    try:
        text = await get_hub().create_watch(
            coin=data["coin"],
            exchange=data["exchange"],
            deposit=data.get("deposit"),
            mode=data.get("mode") or "quiet",
            venues=data.get("venues") or [],
            events=data.get("events") or _default_events(),
        )
    except Exception as exc:
        if query.message:
            await query.message.answer(str(exc))
        return
    await state.clear()
    if query.message:
        await query.message.answer(text)


@router.message(Command("watches"))
async def cmd_watches(message: Message, state: FSMContext) -> None:
    await state.clear()
    text = get_hub().watches_text()
    await message.answer(text or "Наблюдений нет. Добавьте командой /track")


@router.message(Command("status"))
async def cmd_status(message: Message, state: FSMContext, command: CommandObject) -> None:
    if command.args and command.args.strip():
        await state.clear()
        await _answer_status(message, command.args)
        return
    await state.set_state(PickSG.status)
    await message.answer("Введите номер наблюдения")


@router.message(PickSG.status, F.text)
async def on_status_id(message: Message, state: FSMContext) -> None:
    if (message.text or "").startswith("/"):
        return
    await state.clear()
    await _answer_status(message, message.text or "")


async def _answer_status(message: Message, raw: str) -> None:
    try:
        watch_id = int(raw.strip().lstrip("#").split()[0])
        text = await get_hub().status_text(watch_id)
    except Exception as exc:
        await message.answer(str(exc) or "Нужен номер наблюдения")
        return
    await message.answer(text)


@router.message(Command("edit"))
async def cmd_edit(message: Message, state: FSMContext, command: CommandObject) -> None:
    if command.args and command.args.strip():
        await state.clear()
        await _show_edit(message, command.args)
        return
    await state.set_state(PickSG.edit)
    await message.answer("Номер наблюдения, которое нужно изменить")


@router.message(PickSG.edit, F.text)
async def on_edit_id(message: Message, state: FSMContext) -> None:
    if (message.text or "").startswith("/"):
        return
    await state.clear()
    await _show_edit(message, message.text or "")


async def _show_edit(message: Message, raw: str) -> None:
    try:
        watch_id = int(raw.strip().lstrip("#").split()[0])
        watch = get_hub().watches[watch_id]
    except Exception:
        await message.answer("Наблюдение не найдено")
        return
    await message.answer(
        f"#{watch.id} · {watch.coin} · {display_name(watch.exchange)}",
        reply_markup=edit_kb(watch.id, watch.mode),
    )


@router.callback_query(F.data.startswith("ed:mode:"))
async def cb_edit_mode(query: CallbackQuery) -> None:
    watch_id = int((query.data or "").split(":")[2])
    try:
        text = await get_hub().toggle_mode(watch_id)
        watch = get_hub().watches[watch_id]
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer(text)
    if query.message:
        await query.message.edit_reply_markup(reply_markup=edit_kb(watch.id, watch.mode))


@router.callback_query(F.data.startswith("ed:del:"))
async def cb_edit_del(query: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    watch_id = int((query.data or "").split(":")[2])
    try:
        text = await get_hub().delete_watch(watch_id)
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer("Удалено")
    if query.message:
        await query.message.answer(text)


@router.callback_query(F.data.startswith("ed:tf:"))
async def cb_edit_tf(query: CallbackQuery) -> None:
    watch_id = int((query.data or "").split(":")[2])
    try:
        selected = get_hub().timeframes_of(watch_id)
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer()
    if query.message:
        await query.message.answer(
            f"Таймфреймы #{watch_id}. 5m по умолчанию выключен.",
            reply_markup=tf_kb(watch_id, selected),
        )


@router.callback_query(F.data.startswith("ed:events:"))
async def cb_edit_events(query: CallbackQuery) -> None:
    watch_id = int((query.data or "").split(":")[2])
    try:
        events = get_hub().events_of(watch_id)
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer()
    if query.message:
        await query.message.answer(
            f"События #{watch_id}",
            reply_markup=events_kb(events, prefix=f"e{watch_id}"),
        )


@router.callback_query(F.data.regexp(r"^e\d+:ev:"))
async def cb_saved_event(query: CallbackQuery) -> None:
    _prefix, _ev, name = (query.data or "").split(":")
    watch_id = int(_prefix[1:])
    try:
        events = await get_hub().toggle_event(watch_id, name)
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer()
    if query.message:
        await query.message.edit_reply_markup(reply_markup=events_kb(events, prefix=f"e{watch_id}"))


@router.callback_query(F.data.regexp(r"^e\d+:tf:"))
async def cb_saved_event_tf(query: CallbackQuery) -> None:
    prefix, _tf, tf = (query.data or "").split(":")
    watch_id = int(prefix[1:])
    try:
        events = await get_hub().toggle_event_tf(watch_id, tf)
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer()
    if query.message:
        await query.message.edit_reply_markup(reply_markup=events_kb(events, prefix=f"e{watch_id}"))


@router.callback_query(F.data.regexp(r"^e\d+:back$"))
async def cb_saved_event_back(query: CallbackQuery) -> None:
    await query.answer()


@router.callback_query(F.data.startswith("tf:"))
async def cb_tf(query: CallbackQuery) -> None:
    parts = (query.data or "").split(":")
    if len(parts) != 3:
        await query.answer()
        return
    watch_id = int(parts[1])
    action = parts[2]
    if action == "ok":
        await query.answer("Сохранено")
        return
    try:
        selected = await get_hub().toggle_timeframe(watch_id, action)
    except Exception as exc:
        await query.answer(str(exc), show_alert=True)
        return
    await query.answer()
    if query.message:
        await query.message.edit_reply_markup(reply_markup=tf_kb(watch_id, selected))


@router.message(Command("delta"))
async def cmd_delta(message: Message, state: FSMContext, command: CommandObject) -> None:
    if command.args and command.args.strip():
        await state.clear()
        await _answer_delta(message, command.args)
        return
    await state.set_state(PickSG.delta)
    await message.answer("Сообщение вида: SOL 01.12 20:00 02.12 08:00")


@router.message(PickSG.delta, F.text)
async def on_delta(message: Message, state: FSMContext) -> None:
    if (message.text or "").startswith("/"):
        return
    await state.clear()
    await _answer_delta(message, message.text or "")


async def _answer_delta(message: Message, raw: str) -> None:
    try:
        coin, start, end = _parse_delta(raw, get_settings().tz)
        text = await get_hub().delta_report(coin, start, end)
    except Exception as exc:
        await message.answer(str(exc) or "Не разобрал диапазон")
        return
    await message.answer(text)
