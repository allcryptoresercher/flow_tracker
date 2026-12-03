from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from app.analytics.flow import ALERT_TFS, ALL_TFS


def exchanges_kb(venues: list[dict]) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text=v["label"], callback_data=f"tr:ex:{v['exchange']}")]
        for v in venues
    ]
    rows.append([InlineKeyboardButton(text="Отмена", callback_data="tr:cancel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def options_kb(mode: str) -> InlineKeyboardMarkup:
    md = "Режим: расширенный" if mode == "full" else "Режим: тихий"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=md, callback_data="tr:mode")],
            [InlineKeyboardButton(text="События", callback_data="tr:events")],
            [
                InlineKeyboardButton(text="Запустить", callback_data="tr:go"),
                InlineKeyboardButton(text="Отмена", callback_data="tr:cancel"),
            ],
        ]
    )


def events_kb(events: dict, *, prefix: str) -> InlineKeyboardMarkup:
    def mark(flag: bool) -> str:
        return "вкл" if flag else "выкл"

    tfs = events.get("event_tfs") or []
    rows = [
        [InlineKeyboardButton(text=f"Накопление: {mark(events.get('accumulation'))}", callback_data=f"{prefix}:ev:accumulation")],
        [InlineKeyboardButton(text=f"Начало покупок: {mark(events.get('start_buy'))}", callback_data=f"{prefix}:ev:start_buy")],
        [InlineKeyboardButton(text=f"Начало продаж: {mark(events.get('start_sell'))}", callback_data=f"{prefix}:ev:start_sell")],
    ]
    tf_row = []
    for tf in ALERT_TFS:
        label = f"✓ {tf}" if tf in tfs else tf
        tf_row.append(InlineKeyboardButton(text=label, callback_data=f"{prefix}:tf:{tf}"))
    rows.append(tf_row)
    rows.append([InlineKeyboardButton(text="Назад", callback_data=f"{prefix}:back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def edit_kb(watch_id: int, mode: str) -> InlineKeyboardMarkup:
    md = "Режим: расширенный" if mode == "full" else "Режим: тихий"
    i = str(watch_id)
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Таймфреймы", callback_data=f"ed:tf:{i}")],
            [InlineKeyboardButton(text="События", callback_data=f"ed:events:{i}")],
            [InlineKeyboardButton(text=md, callback_data=f"ed:mode:{i}")],
            [InlineKeyboardButton(text="Удалить", callback_data=f"ed:del:{i}")],
        ]
    )


def tf_kb(watch_id: int, selected: list[str]) -> InlineKeyboardMarkup:
    rows = []
    for tf in ALL_TFS:
        mark = "✓ " if tf in selected else ""
        rows.append([InlineKeyboardButton(text=f"{mark}{tf}", callback_data=f"tf:{watch_id}:{tf}")])
    rows.append([InlineKeyboardButton(text="Готово", callback_data=f"tf:{watch_id}:ok")])
    return InlineKeyboardMarkup(inline_keyboard=rows)
