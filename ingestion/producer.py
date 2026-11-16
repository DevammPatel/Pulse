#!/usr/bin/env python3
"""
Simulated NSE/BSE market ticks -> Kafka.

There is no free real-time tick feed for Indian equities, so the ticks are
simulated:

  1. On startup each instrument's price is seeded from Yahoo Finance
     (USE_LIVE_FEED=true), or from the fallback table in instruments.py when
     Yahoo cannot be reached.
  2. From there every tick moves one instrument's price by a small random
     step (geometric Brownian motion) and carries a bid/ask spread and an
     exponentially distributed trade size. The step is sized so that a
     trading day moves a price by 1 to 3 percent, whatever the tick rate.

TARGET_EPS sets how many ticks per second are sent. It is a load generator:
the rate is far above what these instruments really trade at, so volumes and
turnover are not realistic, only prices and spreads are. Every tick carries a
`seq` number that goes up by one, so the streaming job can drop a tick that
was delivered twice and order ticks that share a timestamp.
"""
import json
import math
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

from instruments import FALLBACK_PRICES, INSTRUMENTS

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "market.ticks")
TARGET_EPS = int(os.getenv("TARGET_EPS", "2000"))
USE_LIVE_FEED = os.getenv("USE_LIVE_FEED", "true").lower() == "true"

SLICE_SECONDS = 0.05   # ticks are sent in bursts this long, then the loop sleeps
REPORT_SECONDS = 5.0
MIN_SPREAD = 0.05      # one NSE tick size, in rupees
SPREAD_FRACTION = 0.0002
MEAN_TRADE_SIZE = 250
TRADING_DAY_SECONDS = 6.25 * 3600  # NSE and BSE trade 09:15 to 15:30
DAILY_VOLATILITY = (0.01, 0.03)    # how far a price typically moves in a day

_running = True


def _stop(*_):
    global _running
    _running = False


class TickGenerator:
    """Turns seed prices into an endless stream of ticks.

    Pass a seeded `random.Random` to get the same ticks every time.
    """

    def __init__(self, prices, ticks_per_second=TARGET_EPS, instruments=INSTRUMENTS,
                 rng=None, start_seq=0):
        self.rng = rng or random.Random()
        self.universe = [i for i in instruments if i[0] in prices]
        if not self.universe:
            raise ValueError("no instrument has a seed price")
        self.prices = {sym: float(prices[sym]) for sym, *_ in self.universe}
        # Each instrument gets a daily volatility, spread over the ticks it will
        # get in a trading day. A random walk's spread grows with the square
        # root of its steps, so one step is the daily figure over that root.
        ticks_per_day = max(1.0, ticks_per_second / len(self.universe) * TRADING_DAY_SECONDS)
        self.daily_vol = {sym: self.rng.uniform(*DAILY_VOLATILITY) for sym in self.prices}
        self.vol = {sym: v / math.sqrt(ticks_per_day) for sym, v in self.daily_vol.items()}
        self.seq = start_seq

    def next_tick(self, now=None):
        sym, _yahoo, exchange, sector = self.rng.choice(self.universe)
        vol = self.vol[sym]
        # One geometric Brownian motion step. The -vol^2/2 term keeps the
        # expected price flat instead of drifting upward.
        step = -0.5 * vol * vol + vol * self.rng.gauss(0, 1)
        price = max(0.01, self.prices[sym] * math.exp(step))
        self.prices[sym] = price

        spread = max(MIN_SPREAD, price * SPREAD_FRACTION)
        self.seq += 1
        return {
            "symbol": sym,
            "exchange": exchange,
            "sector": sector,
            "ltp": round(price, 2),  # last traded price
            "bid": round(price - spread / 2, 2),
            "ask": round(price + spread / 2, 2),
            "volume": max(1, int(self.rng.expovariate(1 / MEAN_TRADE_SIZE))),
            "side": "BUY" if self.rng.random() > 0.5 else "SELL",
            "event_time": (now or datetime.now(timezone.utc)).isoformat(),
            "seq": self.seq,
        }


def ticks_per_slice(target_eps, slice_seconds=SLICE_SECONDS):
    return max(1, int(target_eps * slice_seconds))


def seed_prices(use_live_feed=USE_LIVE_FEED):
    """Return {symbol: price}: Yahoo's latest close where it answers, else the fallback."""
    prices = dict(FALLBACK_PRICES)
    if not use_live_feed:
        print("[producer] USE_LIVE_FEED=false -> using fallback seed prices", flush=True)
        return prices
    try:
        import yfinance as yf

        print("[producer] seeding prices from Yahoo Finance...", flush=True)
        data = yf.download(
            tickers=" ".join(yahoo for _, yahoo, _, _ in INSTRUMENTS),
            period="5d", interval="1d",
            progress=False, threads=True, auto_adjust=True,
        )
        seeded = 0
        for sym, yahoo, _exchange, _sector in INSTRUMENTS:
            try:
                last = float(data["Close"][yahoo].dropna().iloc[-1])
            except Exception:
                continue  # keep the fallback for this one
            if last > 0:
                prices[sym] = last
                seeded += 1
        print(f"[producer] seeded {seeded} of {len(INSTRUMENTS)} instruments from Yahoo; "
              "the rest use fallback prices", flush=True)
    except Exception as e:
        print(f"[producer] Yahoo seed failed ({e}); using fallback prices", flush=True)
    return prices


def build_producer():
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "linger.ms": 20,  # wait up to 20 ms to fill a batch
        "batch.num.messages": 50000,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 2_000_000,
        "queue.buffering.max.kbytes": 262_144,
        "acks": "1",
    })


def main():
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    generator = TickGenerator(seed_prices())
    producer = build_producer()
    failed = 0

    def on_delivery(err, _msg):
        nonlocal failed
        if err is not None:
            failed += 1

    print(
        f"[producer] -> {KAFKA_BOOTSTRAP} topic='{KAFKA_TOPIC}' "
        f"target={TARGET_EPS} eps, {len(generator.universe)} instruments",
        flush=True,
    )

    per_slice = ticks_per_slice(TARGET_EPS)
    sent = window_sent = 0
    window_start = time.monotonic()
    next_slice = window_start

    while _running:
        for _ in range(per_slice):
            tick = generator.next_tick()
            payload = json.dumps(tick).encode()
            while True:
                try:
                    producer.produce(KAFKA_TOPIC, key=tick["symbol"].encode(),
                                     value=payload, on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(0.1)  # local queue is full: let it drain, then retry
            sent += 1
            window_sent += 1
        producer.poll(0)  # run delivery callbacks

        now = time.monotonic()
        if now - window_start >= REPORT_SECONDS:
            eps = window_sent / (now - window_start)
            print(f"[producer] sent={sent:,} last_window={eps:,.0f} eps "
                  f"delivery_failures={failed}", flush=True)
            window_sent = 0
            window_start = now

        # Slices are scheduled against the clock, not against the last slice,
        # so a slow slice is made up for instead of lowering the rate for good.
        next_slice += SLICE_SECONDS
        delay = next_slice - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        elif delay < -1.0:
            next_slice = time.monotonic()  # more than a second behind: stop chasing

    print("[producer] flushing...", flush=True)
    producer.flush(30)
    print(f"[producer] done. total sent={sent:,} delivery_failures={failed}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[producer] fatal: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
