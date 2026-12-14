from app.analytics.book import MinuteBook
from app.analytics.flow import (
    BUYING,
    NEUTRAL,
    SELLING,
    FlowEngine,
    FlowParams,
    NotifyBlock,
    ScopeSnap,
    ScopeState,
    WatchEval,
    WindowStats,
    apply_check,
    classify_target,
    compute_imbalance,
    evaluate_scope,
    evaluate_watch,
    min_abs_r_for_z,
)
from app.bot.formatters import format_state_message
from app.utils.fmt import fmt_usd, parse_duration


PARAMS = FlowParams()


def _sell_stats(n: int, cost: float = 10.0) -> WindowStats:
    return WindowStats(buy_usd=0.0, sell_usd=n * cost, sum_sq=n * cost * cost, trade_count=n)


def test_neff_table_matches_spec():
    assert min_abs_r_for_z(4, 2) == 1
    assert min_abs_r_for_z(16, 2) == 0.5
    assert min_abs_r_for_z(64, 2) == 0.25


def test_one_trade_cannot_change_state():
    stats = WindowStats(buy_usd=0, sell_usd=100, sum_sq=10000, trade_count=1)
    imb = compute_imbalance(stats)
    assert imb is not None
    assert imb.n_eff == 1
    assert imb.z <= 1
    assert classify_target(NEUTRAL, imb.r, imb.z, PARAMS) == NEUTRAL


def test_four_equal_sells_reach_z_min():
    imb = compute_imbalance(_sell_stats(4, 10))
    assert imb is not None
    assert round(imb.n_eff, 6) == 4
    assert imb.r == -1
    assert round(imb.z, 6) == 2
    assert classify_target(NEUTRAL, imb.r, imb.z, PARAMS) == SELLING


def test_two_confirms_need_a_new_trade():
    st = ScopeState()
    imb = compute_imbalance(_sell_stats(4, 10))
    assert imb is not None
    first = apply_check(st, target=SELLING, trade_ts=10, now=100, imb=imb)
    assert first is None
    assert st.confirm_count == 1
    stalled = apply_check(st, target=SELLING, trade_ts=10, now=200, imb=imb)
    assert stalled is None
    assert st.confirm_count == 1
    done = apply_check(st, target=SELLING, trade_ts=11, now=300, imb=imb)
    assert done is not None
    assert done.old == NEUTRAL and done.new == SELLING and done.notify


def test_failed_check_resets_confirmation():
    st = ScopeState()
    imb = compute_imbalance(_sell_stats(16, 10))
    assert imb is not None
    apply_check(st, target=SELLING, trade_ts=1, now=10, imb=imb)
    hold = compute_imbalance(WindowStats(buy_usd=50, sell_usd=50, sum_sq=100, trade_count=20))
    assert hold is not None
    assert classify_target(NEUTRAL, hold.r, hold.z, PARAMS) == NEUTRAL
    apply_check(st, target=NEUTRAL, trade_ts=2, now=20, imb=hold)
    assert st.pending_state is None
    apply_check(st, target=SELLING, trade_ts=3, now=30, imb=imb)
    assert st.state == NEUTRAL
    assert st.confirm_count == 1


def test_exit_to_neutral_is_silent_and_remembered():
    st = ScopeState(state=BUYING, entered_at=0)
    weak = compute_imbalance(WindowStats(buy_usd=55, sell_usd=45, sum_sq=25, trade_count=40))
    assert weak is not None
    assert abs(weak.r) < 0.25
    # z may or may not be below 1; force the exit band via r if needed
    target = classify_target(BUYING, 0.05, 3.0, PARAMS)
    assert target == NEUTRAL
    apply_check(
        st,
        target=NEUTRAL,
        trade_ts=1,
        now=100,
        imb=compute_imbalance(WindowStats(buy_usd=52, sell_usd=48, sum_sq=10, trade_count=100)),
    )
    imb = compute_imbalance(WindowStats(buy_usd=52, sell_usd=48, sum_sq=10, trade_count=100))
    assert imb is not None
    st.confirm_count = 1
    st.pending_state = NEUTRAL
    st.marker_trade_ts = 1
    tr = apply_check(st, target=NEUTRAL, trade_ts=2, now=500, imb=imb)
    assert tr is not None and tr.notify is False
    assert st.state == NEUTRAL
    assert st.prev_dir_state == BUYING


def test_empty_window_keeps_state_and_silence_clears_it():
    st = ScopeState(state=BUYING, entered_at=10)
    kept = evaluate_scope(
        st,
        now=1000,
        window_sec=300,
        stats=WindowStats(),
        last_trade_ts=900,
        params=PARAMS,
        tracking_started=0,
    )
    assert kept is None
    assert st.state == BUYING

    evaluate_scope(
        st,
        now=1000,
        window_sec=300,
        stats=_sell_stats(4),
        last_trade_ts=100,
        params=PARAMS,
        tracking_started=0,
    )
    assert st.state == NEUTRAL


def test_flip_bypasses_cooldown_and_batch_merges_timeframes():
    engine = FlowEngine()
    created = 0.0
    now = 100_000.0

    def stats_fn(_venues, _window, ts):
        return _sell_stats(16, 10), ts

    watch = WatchEval(
        watch_id=3,
        created_ts=created,
        timeframes=["15m", "1h"],
        ex_venues=[("binance", "SOL/USDT")],
        agg_venues=[("binance", "SOL/USDT")],
        muted=False,
    )
    assert evaluate_watch(engine, watch, now, PARAMS, stats_fn).alerts == []
    blocks = evaluate_watch(engine, watch, now + 1200, PARAMS, stats_fn).alerts
    assert [b.tf for b in blocks] == ["15m", "1h"]
    text = format_state_message(
        coin="SOL",
        exchange_label="Binance",
        watch_id=3,
        blocks=blocks,
    )
    assert "НАЧАЛО ПРОДАЖ" in text
    assert "ТФ 15m" in text and "ТФ 1h" in text
    assert "#3" in text


def test_divergence_header():
    block = NotifyBlock(
        tf="15m",
        ex=ScopeSnap(True, NEUTRAL, SELLING, -0.61, 2.8, -9000, 15000, 20, 0, None, 0),
        agg=ScopeSnap(False, BUYING, BUYING, 0.12, 1.2, 30000, 250000, 80, 0, None, 0),
    )
    text = format_state_message(
        coin="ARB", exchange_label="Bybit", watch_id=5, blocks=[block]
    )
    assert "РАСХОЖДЕНИЕ" in text
    assert "Продают на бирже наблюдения, рынок в целом покупает." in text
    assert "🟠" in text


def test_earlier_line_after_neutral():
    block = NotifyBlock(
        tf="15m",
        ex=ScopeSnap(True, NEUTRAL, SELLING, -0.54, 3.1, -18000, 33000, 41, 0, BUYING, 3 * 3600 + 20 * 60),
        agg=ScopeSnap(True, NEUTRAL, SELLING, -0.38, 3.4, -61000, 160000, 98, 0, None, 0),
    )
    text = format_state_message(
        coin="SOL", exchange_label="Binance", watch_id=3, blocks=[block]
    )
    assert "НАЧАЛО ПРОДАЖ" in text
    assert "Ранее" not in text
    assert "−$18k" in text or "-$18k" in text
    assert fmt_usd(-18000, signed=True).endswith("$18k")


def test_minute_book_overlaps_window():
    book = MinuteBook()
    book.add("binance", "SOL/USDT", 10, "sell", 100, 2)
    book.add("binance", "SOL/USDT", 890, "buy", 40, 1)
    stats = book.window([("binance", "SOL/USDT")], 0, 900)
    assert stats.sell_usd == 100
    assert stats.buy_usd == 40
    assert stats.trade_count == 2
    assert stats.sell_base == 2
    outside = book.window([("binance", "SOL/USDT")], 100, 200)
    assert outside.trade_count == 0


def test_duration_parser():
    assert parse_duration("2h") == 7200
    assert parse_duration("30m") == 1800
    assert parse_duration("1d") == 86400
    assert fmt_usd(9600) == "$9.6k"
    assert fmt_usd(41000) == "$41k"


def test_series_edits_then_expires():
    from app.analytics.series import EDIT, FLIP, Series, START, expire, open_series, plan

    series = Series()
    assert plan(series, "BUYING", 1000, 900, 900) == START
    open_series(series, "BUYING", 1000, 2.5, 2.5)
    series.message_id = 10
    assert plan(series, "BUYING", 1300, 900, 900) == EDIT
    assert plan(series, "SELLING", 1400, 900, 900) == FLIP
    series = Series(direction="BUYING", last_signal_at=1000, started_at=1000, signals=3)
    assert expire(series, 1000 + 8 * 900 + 1, 900)
    assert series.direction is None


def test_range_needs_two_confirms_and_blocks_on_er():
    from app.analytics.range_regime import ENTER, RangeState, RangeView, step

    view = RangeView(0.31, 3.4, 4, 0, 3.2, 6.1, 0.17, 1.36, 1.32, 1.34, True)
    state = RangeState()
    assert step(state, view, 100, []) is None
    assert step(state, view, 200, []) == ENTER
    trending = RangeView(0.31, 3.4, 4, 0, 2.9, 6.1, 0.99, 1.36, 1.32, 1.34, True)
    blocked = RangeState()
    assert step(blocked, trending, 100, []) is None
    assert blocked.confirm_count == 0


def test_deposit_sizes():
    from app.utils.fmt import parse_track_input

    assert parse_track_input("sol") == ("SOL", None)
    assert parse_track_input("SOL 15к") == ("SOL", 15_000)
    assert parse_track_input("SOL 15кк") == ("SOL", 15_000_000)
    assert parse_track_input("SOL 15ккк") == ("SOL", 15_000_000_000)


def test_pushover_names_ticker_watch_and_both_deltas():
    from app.bot.formatters import format_pushover
    from app.utils.fmt import fmt_price_move

    title, text = format_pushover(
        coin="PLAY",
        watch_id=6,
        exchange_label="MEXC",
        event="НАКОПЛЕНИЕ",
        tf="1h",
        ex_delta=200,
        agg_delta=615,
    )
    assert title == "PLAY · #6 · MEXC · НАКОПЛЕНИЕ"
    assert "MEXC: Δ +$200 · сводно Δ +$615" in text
    assert fmt_price_move(1.0, 1.1) == "цена 1 → 1.1 (+10%)"


def test_accumulation_needs_aggregate_delta_of_200():
    from app.analytics.flow import delta_notable
    from app.analytics.range_regime import ACCUMULATION, DISTRIBUTION, accumulation_visible
    from app.bot.formatters import format_range_message

    assert delta_notable(200) is True
    assert delta_notable(-200) is True
    assert delta_notable(199.99) is False
    assert accumulation_visible(ACCUMULATION, 200) is True
    assert accumulation_visible(ACCUMULATION, 199) is False
    assert accumulation_visible(ACCUMULATION, -1) is False
    assert accumulation_visible(DISTRIBUTION, -500) is True
    text = format_range_message(
        kind=ACCUMULATION,
        coin="H",
        exchange_label="Gate",
        watch_id=21,
        tf="1h",
        low=0.1,
        high=0.11,
        range_pct=3.2,
        rank_pct=20,
        r=0.2,
        z=2.4,
        delta=1000,
        parts=3,
        agg_state="BUYING",
        agg_r=0.11,
        agg_delta=800,
        trend=None,
    )
    assert "Сводно: BUYING · r = +0.11 · Δ +$800" in text


def test_log_line_hides_websocket_token():
    from app.utils.reconnect import short_error

    exc = RuntimeError(
        "Connection to wss://ws-api-spot.kucoin.com/?token=secret-token&connectId=public timed out"
    )
    text = short_error(exc)
    assert "secret-token" not in text
    assert "wss://…" in text
