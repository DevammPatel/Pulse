"""The tick generator: what one tick looks like, and that prices behave."""
import json
import math
import random
from datetime import datetime, timezone

import pytest

from instruments import FALLBACK_PRICES, INSTRUMENTS, SYMBOLS
from producer import TRADING_DAY_SECONDS, TickGenerator, seed_prices, ticks_per_slice


def make(seed=7):
    return TickGenerator(dict(FALLBACK_PRICES), rng=random.Random(seed))


def test_every_instrument_has_a_fallback_price():
    assert set(SYMBOLS) == set(FALLBACK_PRICES)
    assert len(SYMBOLS) == len(set(SYMBOLS)), "duplicate symbol"
    assert {exchange for _, _, exchange, _ in INSTRUMENTS} == {"NSE", "BSE"}


def test_tick_has_the_fields_the_streaming_job_parses():
    tick = make().next_tick()
    assert set(tick) == {"symbol", "exchange", "sector", "ltp", "bid", "ask",
                         "volume", "side", "event_time", "seq"}
    json.dumps(tick)  # must be serialisable as it is
    assert datetime.fromisoformat(tick["event_time"]).tzinfo is not None


def test_ticks_are_valid_market_data():
    gen = make()
    for _ in range(5000):
        t = gen.next_tick()
        assert t["symbol"] in FALLBACK_PRICES
        assert t["exchange"] in {"NSE", "BSE"}
        assert t["side"] in {"BUY", "SELL"}
        assert t["volume"] >= 1
        assert 0 < t["bid"] <= t["ltp"] <= t["ask"]
        assert t["ask"] - t["bid"] >= 0.04  # at least one tick size, allowing for rounding


def test_seq_goes_up_by_one():
    gen = make()
    assert [gen.next_tick()["seq"] for _ in range(100)] == list(range(1, 101))


def test_same_seed_gives_the_same_ticks():
    now = datetime(2026, 1, 5, 9, 15, tzinfo=timezone.utc)
    a, b = make(3), make(3)
    assert [a.next_tick(now) for _ in range(200)] == [b.next_tick(now) for _ in range(200)]


def test_price_moves_match_the_daily_volatility():
    # One tick a second per instrument, for ten simulated minutes. A random walk
    # spreads with the square root of time, so each price should have moved by
    # about daily_vol * sqrt(10 minutes / one trading day), and never 5 times that.
    gen = TickGenerator(dict(FALLBACK_PRICES), ticks_per_second=len(SYMBOLS), rng=random.Random(7))
    seconds = 600
    for _ in range(len(SYMBOLS) * seconds):
        gen.next_tick()
    moves = []
    for sym, price in gen.prices.items():
        expected = gen.daily_vol[sym] * math.sqrt(seconds / TRADING_DAY_SECONDS)
        move = abs(math.log(price / FALLBACK_PRICES[sym]))
        assert move < 5 * expected, sym
        moves.append(move / expected)
    # ...and they did move: on average by roughly one expected move.
    assert 0.3 < sum(moves) / len(moves) < 2.0


def test_a_faster_producer_does_not_make_prices_wilder():
    slow = TickGenerator(dict(FALLBACK_PRICES), ticks_per_second=100, rng=random.Random(1))
    fast = TickGenerator(dict(FALLBACK_PRICES), ticks_per_second=10_000, rng=random.Random(1))
    for sym in SYMBOLS:
        assert slow.daily_vol[sym] == fast.daily_vol[sym]
        assert fast.vol[sym] == pytest.approx(slow.vol[sym] / 10)  # 100x the ticks, a tenth the step


def test_unknown_instruments_are_left_out():
    gen = TickGenerator({"TCS": 100.0, "NOT_A_SYMBOL": 1.0}, rng=random.Random(1))
    assert {gen.next_tick()["symbol"] for _ in range(50)} == {"TCS"}
    with pytest.raises(ValueError):
        TickGenerator({"NOT_A_SYMBOL": 1.0})


def test_ticks_per_slice():
    assert ticks_per_slice(10_000) == 500
    assert ticks_per_slice(1) == 1  # never zero, or nothing would be sent


def test_seed_prices_without_the_live_feed_uses_the_fallback():
    assert seed_prices(use_live_feed=False) == FALLBACK_PRICES
