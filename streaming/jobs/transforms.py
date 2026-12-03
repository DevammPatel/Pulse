"""
The DataFrame logic of the streaming job, one function per step:

    Kafka records -> to_bronze -> parse_ticks -> dedupe -> to_silver -> to_candles

Nothing here reads or writes anything, so the same functions run on a stream
in the job and on a small static DataFrame in the tests.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# How late a tick may arrive and still be counted. Ticks older than the newest
# one seen by more than this are dropped, and a candle is final this long after
# its minute ends.
WATERMARK = "10 seconds"

TICK_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("exchange", StringType()),
    StructField("sector", StringType()),
    StructField("ltp", DoubleType()),
    StructField("bid", DoubleType()),
    StructField("ask", DoubleType()),
    StructField("volume", LongType()),
    StructField("side", StringType()),
    StructField("event_time", StringType()),
    StructField("seq", LongType()),
])


def to_bronze(raw: DataFrame) -> DataFrame:
    """The Kafka record as it arrived, with where it came from.

    Partitioned by the hour Kafka received it, so old hours can be dropped
    without rewriting any file.
    """
    return raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_time"),
        F.to_date(F.col("timestamp")).alias("event_date"),
        F.hour(F.col("timestamp")).alias("event_hour"),
    )


def parse_ticks(bronze: DataFrame) -> DataFrame:
    """Parse bronze's JSON payload into typed columns and keep only valid ticks.

    A record that is not valid JSON, or breaks a rule below, is left out here
    and stays in bronze.

    json_tuple is used instead of from_json on purpose. Spark's optimizer
    copies a from_json call into every column and filter that uses one of its
    fields, so each payload was parsed eight times; json_tuple parses it once.
    It returns strings, which are then cast to the types in TICK_SCHEMA. A
    value that does not fit its type becomes null and the row is dropped.
    """
    names = [f.name for f in TICK_SCHEMA.fields]
    return (
        bronze.select(F.json_tuple("payload", *names).alias(*names))
        .select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in TICK_SCHEMA.fields])
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter(F.col("symbol").isNotNull() & F.col("event_time").isNotNull())
        .filter((F.col("ltp") > 0) & (F.col("bid") > 0) & (F.col("volume") >= 1))
        .filter(F.col("ask") >= F.col("bid"))
        .withColumn("spread", F.round(F.col("ask") - F.col("bid"), 4))
        .withColumn("trade_value", F.round(F.col("ltp") * F.col("volume"), 2))
    )


DEDUPE_KEY = ["symbol", "event_time", "seq"]


def dedupe(ticks: DataFrame) -> DataFrame:
    """Drop a tick that was delivered more than once.

    The producer numbers its ticks, so (symbol, event_time, seq) names one
    tick. On a stream only duplicates that arrive within the watermark are
    caught, which keeps the memory this needs bounded. On a static DataFrame
    (a backfill, or the tests) every duplicate is caught.
    """
    if not ticks.isStreaming:
        return ticks.dropDuplicates(DEDUPE_KEY)
    return (
        ticks.withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(DEDUPE_KEY)
    )


def to_silver(ticks: DataFrame) -> DataFrame:
    """Add the columns the silver table is partitioned by."""
    return (
        ticks.withColumn("event_date", F.to_date("event_time"))
        .withColumn("event_hour", F.hour("event_time"))
    )


def to_candles(silver: DataFrame) -> DataFrame:
    """One OHLCV row per symbol per minute, from silver ticks.

    On a stream, a candle is written once: when the watermark passes the end
    of its minute.

    Open and close are the first and last tick by event time, with `seq`
    breaking ties. `first()` and `last()` would take whichever row Spark
    happened to read first, which is not the same thing.
    """
    order = F.struct("event_time", "seq")
    return (
        silver.withWatermark("event_time", WATERMARK)
        .groupBy(
            F.window("event_time", "1 minute").alias("w"),
            "symbol", "exchange", "sector",
        )
        .agg(
            F.min_by("ltp", order).alias("open"),
            F.max("ltp").alias("high"),
            F.min("ltp").alias("low"),
            F.max_by("ltp", order).alias("close"),
            F.sum("volume").alias("volume"),
            F.round(F.sum("trade_value"), 2).alias("turnover"),
            F.count("*").alias("tick_count"),
            F.avg("spread").alias("avg_spread"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "symbol", "exchange", "sector",
            "open", "high", "low", "close",
            "volume", "turnover", "tick_count", "avg_spread",
            F.to_date(F.col("w.start")).alias("event_date"),
        )
    )
