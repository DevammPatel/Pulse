"""
Upkeep of the Delta tables: drop old ticks, merge small files, delete the
files nothing points at any more.

It runs inside the streaming job rather than from Airflow or Trino. Delta on
S3 is only safe when every writer to a table lives in the same Spark driver:
S3 cannot refuse a second writer that tries to commit the same version, so a
compaction from Trino could silently overwrite a commit from the stream.
"""
import threading
import traceback
from datetime import datetime, timedelta, timezone


def retention_predicate(now: datetime, keep_hours: int) -> str:
    """SQL that matches every (event_date, event_hour) partition older than `keep_hours`.

    It only names partition columns, so Delta drops whole files and rewrites none.
    """
    cutoff = (now.astimezone(timezone.utc) - timedelta(hours=keep_hours)).replace(
        minute=0, second=0, microsecond=0)
    day = cutoff.strftime("%Y-%m-%d")
    return (f"event_date < DATE'{day}' "
            f"OR (event_date = DATE'{day}' AND event_hour < {cutoff.hour})")


def run_once(spark, tables, raw_retention_hours, vacuum_retain_hours, now=None):
    """One round of upkeep. `tables` is a list of (path, has_hour_partitions)."""
    now = now or datetime.now(timezone.utc)
    for path, hourly in tables:
        try:
            if hourly and raw_retention_hours > 0:
                spark.sql(f"DELETE FROM delta.`{path}` "
                          f"WHERE {retention_predicate(now, raw_retention_hours)}")
            spark.sql(f"OPTIMIZE delta.`{path}`")
            spark.sql(f"VACUUM delta.`{path}` RETAIN {vacuum_retain_hours} HOURS")
            print(f"[maintenance] {path}: retention, compaction and vacuum done", flush=True)
        except Exception:
            # A failed round is retried on the next one; it must not stop the stream.
            print(f"[maintenance] {path} failed:\n{traceback.format_exc()}", flush=True)


def start(spark, tables, interval_minutes, raw_retention_hours, vacuum_retain_hours):
    """Run upkeep every `interval_minutes` on a background thread. Returns a stop event."""
    stop = threading.Event()

    def loop():
        while not stop.wait(interval_minutes * 60):
            # Its own pool, so a long compaction shares the cores with the stream
            # instead of queueing in front of it.
            spark.sparkContext.setLocalProperty("spark.scheduler.pool", "maintenance")
            run_once(spark, tables, raw_retention_hours, vacuum_retain_hours)

    threading.Thread(target=loop, name="maintenance", daemon=True).start()
    return stop
