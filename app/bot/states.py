from aiogram.fsm.state import State, StatesGroup


class TrackSG(StatesGroup):
    coin = State()
    exchange = State()
    options = State()
    events = State()


class PickSG(StatesGroup):
    status = State()
    edit = State()
    delta = State()
