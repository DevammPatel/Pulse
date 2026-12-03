"""
The Spark logic, run on small static DataFrames.

Needs Java and pyspark, so these are skipped where pyspark is not installed.
`make test-spark` runs them inside the Spark image.
"""
import json
from datetime import datetime, timezone

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql.types import (  # noqa: E402
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import transforms  # noqa: E402

KAFKA_SCHEMA = StructType([
    StructField("key", BinaryType()),
    StructField("value", BinaryType()),
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("timestamp", TimestampType()),
])


def tick(symbol="TCS", ltp=100.0, time="2026-01-05T09:15:01+00:00", seq=1, **over):
    t = {"symbol": symbol, "exchange": "NSE", "sector": "IT", "ltp": ltp,
         "bid": ltp - 0.05, "ask": ltp + 0.05, "volume": 10, "side": "BUY",
         "event_time": time, "seq": seq}
    t.update(over)
    return t


def bronze(spark, payloads):
    return transforms.to_bronze(kafka(spark, payloads))


def kafka(spark, payloads):
    """A DataFrame shaped like what the Kafka source returns."""
    received = datetime(2026, 1, 5, 9, 15, 2, tzinfo=timezone.utc)
    rows = [
        ((p.get("symbol") or "?").encode() if isinstance(p, dict) else b"?",
         (json.dumps(p) if isinstance(p, dict) else p).encode(),
         "market.ticks", 0, i, received)
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


def test_bronze_keeps_every_record_as_it_arrived(spark):
    raw = kafka(spark, [tick(), "not json at all"])
    rows = transforms.to_bronze(raw).orderBy("offset").collect()
    assert [r.payload for r in rows][1] == "not json at all"
    assert rows[0].kafka_key == "TCS"
    assert (str(rows[0].event_date), rows[0].event_hour) == ("2026-01-05", 9)


def test_parse_types_the_tick_and_adds_spread_and_value(spark):
    row = transforms.parse_ticks(bronze(spark, [tick(ltp=200.0, volume=3)])).collect()[0]
    assert row.event_time == datetime(2026, 1, 5, 9, 15, 1)
    assert row.spread == pytest.approx(0.10)
    assert row.trade_value == pytest.approx(600.0)
    assert row.seq == 1


def test_invalid_ticks_are_left_out_of_silver(spark):
    bad = [
        "not json at all",
        tick(symbol=None),
        tick(ltp=0.0),
        tick(bid=-1.0),
        tick(bid=101.0, ask=100.0),          # crossed quote
        tick(volume=0),
        tick(time="yesterday"),
    ]
    good = tick(symbol="INFY")
    out = transforms.parse_ticks(bronze(spark, bad + [good])).collect()
    assert [r.symbol for r in out] == ["INFY"]


def test_duplicate_ticks_are_dropped(spark):
    same = tick(seq=5)
    out = transforms.dedupe(transforms.parse_ticks(bronze(spark, [same, same, tick(seq=6)])))
    assert sorted(r.seq for r in out.collect()) == [5, 6]


def test_silver_has_date_and_hour_partitions(spark):
    out = transforms.to_silver(transforms.parse_ticks(
        bronze(spark, [tick(time="2026-01-05T23:59:59+00:00")]))).collect()[0]
    assert (str(out.event_date), out.event_hour) == ("2026-01-05", 23)


def test_candle_open_and_close_follow_event_time_not_arrival_order(spark):
    # Arrives out of order: the last tick of the minute comes first.
    ticks = [
        tick(ltp=103.0, time="2026-01-05T09:15:50+00:00", seq=4, volume=1),
        tick(ltp=101.0, time="2026-01-05T09:15:01+00:00", seq=1, volume=2),
        tick(ltp=99.0, time="2026-01-05T09:15:20+00:00", seq=2, volume=3),
        tick(ltp=105.0, time="2026-01-05T09:15:30+00:00", seq=3, volume=4),
    ]
    candle = transforms.to_candles(transforms.parse_ticks(bronze(spark, ticks))).collect()
    assert len(candle) == 1
    c = candle[0]
    assert (c.open, c.high, c.low, c.close) == (101.0, 105.0, 99.0, 103.0)
    assert (c.volume, c.tick_count) == (10, 4)
    assert c.turnover == pytest.approx(103.0 + 202.0 + 297.0 + 420.0)
    assert c.window_start == datetime(2026, 1, 5, 9, 15)
    assert c.window_end == datetime(2026, 1, 5, 9, 16)


def test_ticks_with_the_same_timestamp_are_ordered_by_seq(spark):
    same = "2026-01-05T09:15:10+00:00"
    ticks = [tick(ltp=102.0, time=same, seq=2), tick(ltp=101.0, time=same, seq=1),
             tick(ltp=103.0, time=same, seq=3)]
    c = transforms.to_candles(transforms.parse_ticks(bronze(spark, ticks))).collect()[0]
    assert (c.open, c.close) == (101.0, 103.0)


def test_one_candle_per_symbol_per_minute(spark):
    ticks = [
        tick(symbol="TCS", time="2026-01-05T09:15:10+00:00", seq=1),
        tick(symbol="TCS", time="2026-01-05T09:16:10+00:00", seq=2),
        tick(symbol="INFY", time="2026-01-05T09:15:10+00:00", seq=3),
    ]
    out = transforms.to_candles(transforms.parse_ticks(bronze(spark, ticks)))
    keys = sorted((r.symbol, r.window_start.minute) for r in out.collect())
    assert keys == [("INFY", 15), ("TCS", 15), ("TCS", 16)]
