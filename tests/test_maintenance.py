"""The table upkeep: which partitions retention deletes, and a full round on a real Delta table."""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import maintenance
from maintenance import retention_predicate

NOW = datetime(2026, 3, 10, 14, 37, tzinfo=timezone.utc)


def test_cutoff_is_the_start_of_the_hour():
    now = datetime(2026, 3, 10, 14, 37, 12, tzinfo=timezone.utc)
    assert retention_predicate(now, 2) == (
        "event_date < DATE'2026-03-10' "
        "OR (event_date = DATE'2026-03-10' AND event_hour < 12)"
    )


def test_cutoff_crosses_midnight():
    now = datetime(2026, 3, 10, 1, 5, tzinfo=timezone.utc)
    assert retention_predicate(now, 3) == (
        "event_date < DATE'2026-03-09' "
        "OR (event_date = DATE'2026-03-09' AND event_hour < 22)"
    )


def test_cutoff_is_in_utc_whatever_the_callers_timezone():
    ist = timezone(timedelta(hours=5, minutes=30))
    now = datetime(2026, 3, 10, 20, 7, tzinfo=ist)  # 14:37 UTC
    assert "event_hour < 12" in retention_predicate(now, 2)


def data_files(path):
    return [f for f in Path(path).rglob("*.parquet") if "_delta_log" not in f.parts]


def test_a_round_of_upkeep_trims_compacts_and_keeps_the_rest(spark, tmp_path):
    path = str(tmp_path / "ticks")
    # Hours 10 to 14 of one day, written as five small appends each, like a stream.
    for hour in range(10, 15):
        for part in range(5):
            rows = [(f"TCS-{hour}-{part}-{i}", date(2026, 3, 10), hour) for i in range(20)]
            (spark.createDataFrame(rows, "id string, event_date date, event_hour int")
             .coalesce(1).write.format("delta").mode("append")
             .partitionBy("event_date", "event_hour").save(path))
    assert len(data_files(path)) == 25

    maintenance.run_once(spark, [(path, True)], raw_retention_hours=2, vacuum_retain_hours=0, now=NOW)

    table = spark.read.format("delta").load(path)
    # Hours 10 and 11 are older than two hours and are gone; 12, 13 and 14 are whole.
    assert sorted(r.event_hour for r in table.select("event_hour").distinct().collect()) == [12, 13, 14]
    assert table.count() == 3 * 5 * 20
    # Each remaining hour was compacted from five files to one, and vacuum
    # deleted the files that are no longer part of the table.
    assert len(table.inputFiles()) == 3
    assert len(data_files(path)) == 3


def test_upkeep_never_trims_a_table_without_hour_partitions(spark, tmp_path):
    path = str(tmp_path / "candles")
    for day in (1, 9):
        (spark.createDataFrame([(f"c{day}", date(2026, 3, day))], "id string, event_date date")
         .write.format("delta").mode("append").partitionBy("event_date").save(path))

    maintenance.run_once(spark, [(path, False)], raw_retention_hours=2, vacuum_retain_hours=0, now=NOW)

    assert spark.read.format("delta").load(path).count() == 2  # candles are kept for good


def test_a_failing_table_does_not_stop_the_others(spark, tmp_path, capsys):
    good = str(tmp_path / "good")
    (spark.createDataFrame([("a", date(2026, 3, 10))], "id string, event_date date")
     .write.format("delta").partitionBy("event_date").save(good))

    maintenance.run_once(spark, [(str(tmp_path / "missing"), False), (good, False)],
                         raw_retention_hours=2, vacuum_retain_hours=0, now=NOW)

    out = capsys.readouterr().out
    assert "missing failed" in out
    assert f"{good}: retention, compaction and vacuum done" in out
