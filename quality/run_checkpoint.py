#!/usr/bin/env python3
"""
Data-quality gate for the silver ticks, using Great Expectations.

Checks the last QUALITY_LOOKBACK_MIN minutes of delta.market.silver_market_ticks
through Trino, prints one line per expectation, and exits non-zero when one
fails, so Airflow does not build the dbt marts on bad data.

Exit codes: 0 all passed, 1 an expectation failed, 2 no recent ticks to check.

Run:  make quality
"""
import os
import sys
from datetime import datetime, timedelta, timezone

TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
LOOKBACK_MIN = int(os.getenv("QUALITY_LOOKBACK_MIN", "15"))
SETTLE_SECONDS = 10
SILVER = "delta.market.silver_market_ticks"
# The rows to check, as a view. Great Expectations can read the columns of a
# table or a view through Trino, but not of a bare query.
VIEW_SCHEMA, VIEW_NAME = "staging", "quality_recent_silver_ticks"

# Kept in step with ingestion/instruments.py by tests/test_project.py.
KNOWN_SYMBOLS = [
    "RELIANCE", "TCS", "HDFCBANK", "INFY", "ICICIBANK", "HINDUNILVR", "SBIN",
    "BHARTIARTL", "ITC", "KOTAKBANK", "LT", "AXISBANK", "ASIANPAINT", "MARUTI",
    "SUNPHARMA", "TMPV", "WIPRO", "NESTLEIND", "ULTRACEMCO", "TITAN",
    "BAJFINANCE", "HCLTECH",
]

REQUIRED_COLUMNS = ["symbol", "exchange", "sector", "ltp", "bid", "ask", "volume",
                    "side", "event_time", "seq", "spread", "trade_value"]


def window_query(end, lookback_min=LOOKBACK_MIN):
    """The rows to check: the `lookback_min` minutes of ticks up to `end` (UTC).

    The bounds are fixed timestamps, not `current_timestamp`, so every check
    sees the same rows while the stream keeps writing. The date filter keeps
    Trino from opening older partitions.
    """
    start = end - timedelta(minutes=lookback_min)
    stamp = "%Y-%m-%d %H:%M:%S.%f"
    return (
        f"SELECT * FROM {SILVER} "
        f"WHERE event_date >= DATE '{start:%Y-%m-%d}' "
        f"AND event_time > TIMESTAMP '{start.strftime(stamp)[:-3]} UTC' "
        f"AND event_time <= TIMESTAMP '{end.strftime(stamp)[:-3]} UTC'"
    )


def expectations(v):
    """Run every expectation on validator `v`. Returns [(label, result)]."""
    return [
        # Schema
        *[(f"column present: {c}", v.expect_column_to_exist(c)) for c in REQUIRED_COLUMNS],
        # Completeness
        ("symbol not null", v.expect_column_values_to_not_be_null("symbol")),
        ("ltp not null", v.expect_column_values_to_not_be_null("ltp")),
        ("event_time not null", v.expect_column_values_to_not_be_null("event_time")),
        # Validity
        ("ltp positive", v.expect_column_values_to_be_between("ltp", min_value=0, strict_min=True)),
        ("bid positive", v.expect_column_values_to_be_between("bid", min_value=0, strict_min=True)),
        ("volume >= 1", v.expect_column_values_to_be_between("volume", min_value=1)),
        ("spread not negative", v.expect_column_values_to_be_between("spread", min_value=0)),
        ("side is BUY or SELL", v.expect_column_values_to_be_in_set("side", ["BUY", "SELL"])),
        ("exchange is NSE or BSE", v.expect_column_values_to_be_in_set("exchange", ["NSE", "BSE"])),
        ("symbol is a known instrument", v.expect_column_values_to_be_in_set("symbol", KNOWN_SYMBOLS)),
        # Consistency
        ("ask >= bid", v.expect_column_pair_values_a_to_be_greater_than_b("ask", "bid", or_equal=True)),
        # Coverage: with thousands of ticks a second, every instrument trades in any window
        ("every instrument traded", v.expect_column_distinct_values_to_equal_set("symbol", KNOWN_SYMBOLS)),
    ]


def newest_tick(cursor):
    """(event time of the newest silver tick, its age in seconds), or (None, None)."""
    cursor.execute(
        f"SELECT max(event_time), date_diff('second', max(event_time), current_timestamp) "
        f"FROM {SILVER} WHERE event_date >= current_date - interval '1' day"
    )
    newest, age = cursor.fetchone()
    if isinstance(newest, str):  # the client returns timestamps as text or datetime
        newest = datetime.fromisoformat(newest.replace(" UTC", "+00:00"))
    return newest, age


def run():
    import great_expectations as gx

    import trino

    cursor = trino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT, user="quality").cursor()
    newest, age = newest_tick(cursor)
    if newest is None or age > LOOKBACK_MIN * 60:
        print(f"[quality] no silver tick in the last {LOOKBACK_MIN} min. Is the pipeline running?")
        return 2

    # Stop a few seconds short of the newest tick: rows that close to the end
    # of the table may still be arriving.
    end = newest.astimezone(timezone.utc).replace(tzinfo=None) - timedelta(seconds=SETTLE_SECONDS)
    cursor.execute(f"CREATE OR REPLACE VIEW delta.{VIEW_SCHEMA}.{VIEW_NAME} AS {window_query(end)}")
    cursor.fetchall()

    context = gx.get_context(mode="ephemeral")
    datasource = context.sources.add_sql(
        name="trino",
        connection_string=f"trino://quality@{TRINO_HOST}:{TRINO_PORT}/delta",
        # Run the checks on the view itself instead of copying its rows to a temp table.
        create_temp_table=False,
    )
    asset = datasource.add_table_asset(
        name="recent_silver_ticks", table_name=VIEW_NAME, schema_name=VIEW_SCHEMA)
    context.add_or_update_expectation_suite("silver_market_ticks")
    validator = context.get_validator(
        batch_request=asset.build_batch_request(),
        expectation_suite_name="silver_market_ticks",
    )

    rows = validator.expect_table_row_count_to_be_between(min_value=1)
    count = rows.result.get("observed_value", 0)
    print(f"[quality] checking {count:,} silver ticks: the {LOOKBACK_MIN} min up to {end:%H:%M:%S} UTC "
          f"(newest tick is {age} s old)", flush=True)
    if not rows.success:
        print("[quality] no rows in the window. Is the pipeline running?")
        return 2

    results = expectations(validator)
    failed = []
    for label, result in results:
        print(f"  [{'PASS' if result.success else 'FAIL'}] {label}", flush=True)
        if not result.success:
            failed.append(label)
            print(f"         {result.result}")

    total = len(results)
    print(f"\n[quality] {total - len(failed)}/{total} passed")
    if failed:
        print("[quality] failed: " + ", ".join(failed))
        return 1
    print("[quality] all expectations passed")
    return 0


if __name__ == "__main__":
    sys.exit(run())
