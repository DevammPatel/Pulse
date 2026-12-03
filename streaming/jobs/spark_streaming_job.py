#!/usr/bin/env python3
"""
Spark Structured Streaming: Kafka market.ticks -> Delta Lake on the S3 lake.

Three streaming queries, each feeding the next:

  Kafka  -> bronze/market_ticks   every Kafka record as it arrived
  bronze -> silver/market_ticks   parsed, typed, valid, de-duplicated ticks
  silver -> gold/ohlc_1min        1-minute OHLCV candles per symbol

Kafka is read once. Silver and gold read the Delta table before them as a
stream, so either can be rebuilt from the table it reads, and each has its own
checkpoint and can fail and restart without the others. The DataFrame logic is
in transforms.py; table upkeep (retention, compaction, vacuum) is in
maintenance.py and runs on a background thread of this same driver.
"""
import os
import subprocess
import threading

from pyspark.sql import SparkSession

import maintenance
import transforms

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "market.ticks")
LAKE_ENDPOINT = os.getenv("LAKE_ENDPOINT", "http://seaweedfs:8333")
LAKE_ACCESS_KEY = os.getenv("LAKE_ACCESS_KEY", "lakeadmin")
LAKE_SECRET_KEY = os.getenv("LAKE_SECRET_KEY", "lakeadmin")
LAKE = f"s3a://{os.getenv('LAKE_BUCKET', 'lakehouse')}"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")

MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "200000"))
# How many of the table's files silver and gold read per micro-batch. Bronze
# writes up to three files a batch, so 12 is about four of its batches.
MAX_FILES_PER_TRIGGER = int(os.getenv("MAX_FILES_PER_TRIGGER", "12"))
# The memory RocksDB may use for de-duplication and candle state. It is a hard
# limit: a micro-batch that needs more fails.
STATE_MEMORY_MB = int(os.getenv("SPARK_STATE_MEMORY_MB", "128"))
# After a query fails, how long the JVM gets to shut down before it is killed.
EXIT_TIMEOUT_SECONDS = 60
RAW_RETENTION_HOURS = int(os.getenv("RAW_RETENTION_HOURS", "2"))
MAINTENANCE_INTERVAL_MIN = int(os.getenv("MAINTENANCE_INTERVAL_MIN", "15"))
VACUUM_RETAIN_HOURS = int(os.getenv("VACUUM_RETAIN_HOURS", "1"))

BRONZE = f"{LAKE}/bronze/market_ticks"
SILVER = f"{LAKE}/silver/market_ticks"
GOLD = f"{LAKE}/gold/ohlc_1min"

# Old commits and removed files are kept this long for readers that started
# before a change. Short, because a commit lands every few seconds.
TABLE_PROPERTIES = {
    "delta.logRetentionDuration": "interval 1 days",
    "delta.deletedFileRetentionDuration": f"interval {VACUUM_RETAIN_HOURS} hours",
}


def build_spark():
    return (
        SparkSession.builder.appName("pulse-streaming")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3A -> the lake
        .config("spark.hadoop.fs.s3a.endpoint", LAKE_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", LAKE_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", LAKE_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Timestamps and the date/hour partitions are UTC whatever the host is set to.
        .config("spark.sql.session.timeZone", "UTC")
        # Sized for one small machine. Spark's and Delta's defaults (200 shuffle
        # partitions, 50 partitions to read a table's own log) assume a cluster;
        # here they would spend most of the CPU starting near-empty tasks.
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.scheduler.mode", "FAIR")
        # Whole-stage code generation compiles a new class for most micro-batches
        # of a stateful query, because the batch's watermark is written into the
        # code. For batches this small the compiling costs more than it saves:
        # with it off, the job used about 9% less CPU and 10% less memory.
        .config("spark.sql.codegen.wholeStage", "false")
        # The UI keeps a history of every job on the heap; a stream starts
        # several jobs every few seconds.
        .config("spark.ui.retainedJobs", "100")
        .config("spark.ui.retainedStages", "100")
        .config("spark.ui.retainedTasks", "1000")
        .config("spark.sql.ui.retainedExecutions", "50")
        # De-duplication remembers every recent tick: about 250,000 of them at
        # 10,000 ticks a second. RocksDB keeps that on disk and in a fixed amount
        # of memory outside the JVM heap; the default store keeps several copies
        # of it on the heap.
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        # Save only what changed after each micro-batch, and a full copy now and
        # then in the background. Saving a full copy every batch took longer than
        # the batch itself, and the silver table fell further and further behind.
        .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
        .config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
        .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", str(STATE_MEMORY_MB))
        # Compaction merges files below this size into files of about this size,
        # and leaves the ones it already made alone.
        .config("spark.databricks.delta.optimize.minFileSize", str(128 * 1024 * 1024))
        .config("spark.databricks.delta.optimize.maxFileSize", str(128 * 1024 * 1024))
        # Allows VACUUM to keep less than Delta's default of 7 days.
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .getOrCreate()
    )


def ensure_table(spark, path, schema, partition_cols):
    """Create the Delta table if it is not there yet.

    Creating it up front sets the table properties before the first write, and
    lets Trino register the table before any tick has arrived.
    """
    columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in schema.fields)
    properties = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS delta.`{path}` ({columns}) USING DELTA "
        f"PARTITIONED BY ({', '.join(partition_cols)}) TBLPROPERTIES ({properties})"
    )


def read_table(spark, path):
    """Read a Delta table as a stream: what is there now, then every new commit."""
    return (
        spark.readStream.format("delta")
        # The retention step deletes whole old partitions. Without this the
        # stream would stop at the first delete.
        .option("ignoreDeletes", "true")
        # Read what is already in the table oldest first, so a restart from
        # scratch does not treat older rows as late and drop them.
        .option("withEventTimeOrder", "true")
        # Cap a micro-batch. After a stall the stream would otherwise read the
        # whole backlog at once, and one huge batch can run RocksDB out of memory.
        .option("maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        .load(path)
    )


def write(df, name, path, partition_cols, trigger):
    return (
        df.writeStream.format("delta")
        .queryName(name)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{name}")
        .partitionBy(*partition_cols)
        .trigger(processingTime=trigger)
        .start(path)
    )


def report_progress(queries, stop, every_seconds=60):
    """Log each query's rate and batch time, so falling behind shows in the logs."""
    while not stop.wait(every_seconds):
        for q in queries:
            p = q.lastProgress
            if not p:
                continue
            state_rows = sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", []))
            ms = p["durationMs"]
            print(
                f"[streaming] {q.name}: batch {p['batchId']} "
                f"in={p.get('inputRowsPerSecond') or 0:,.0f}/s "
                f"out={p.get('processedRowsPerSecond') or 0:,.0f}/s "
                f"rows={p['numInputRows']:,} "
                f"took={ms.get('triggerExecution', 0) / 1000:.1f}s "
                f"(plan {ms.get('queryPlanning', 0) / 1000:.1f}s, run {ms.get('addBatch', 0) / 1000:.1f}s) "
                f"state_rows={state_rows:,}",
                flush=True,
            )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        # Only used the first time; after that each query resumes from its checkpoint.
        .option("startingOffsets", "earliest")
        # Caps one micro-batch, so a backlog is worked off in steps.
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        # Kafka only keeps a few minutes of ticks. After a long stop, carry on
        # from what is still there instead of failing.
        .option("failOnDataLoss", "false")
        .load()
    )

    hourly = ["event_date", "event_hour"]

    bronze = transforms.to_bronze(raw)
    ensure_table(spark, BRONZE, bronze.schema, hourly)

    ticks = transforms.dedupe(transforms.parse_ticks(read_table(spark, BRONZE)))
    silver = transforms.to_silver(ticks)
    ensure_table(spark, SILVER, silver.schema, hourly)

    candles = transforms.to_candles(read_table(spark, SILVER))
    ensure_table(spark, GOLD, candles.schema, ["event_date"])

    queries = [
        write(bronze, "bronze_market_ticks", BRONZE, hourly, "5 seconds"),
        write(silver, "silver_market_ticks", SILVER, hourly, "5 seconds"),
        write(candles, "gold_ohlc_1min", GOLD, ["event_date"], "10 seconds"),
    ]
    print("[streaming] bronze/silver/gold queries started", flush=True)

    stop_background = maintenance.start(
        spark,
        tables=[(BRONZE, True), (SILVER, True), (GOLD, False)],
        interval_minutes=MAINTENANCE_INTERVAL_MIN,
        raw_retention_hours=RAW_RETENTION_HOURS,
        vacuum_retain_hours=VACUUM_RETAIN_HOURS,
    )

    threading.Thread(target=report_progress, args=(queries, stop_background),
                     name="progress", daemon=True).start()

    try:
        spark.streams.awaitAnyTermination()
    except Exception:
        if context_stopped(spark):
            # `docker stop`: the JVM got the signal and shut Spark down, which
            # cancels the micro-batch in flight. Nothing is left half-written:
            # a batch only counts once its Delta commit lands, and the next
            # start redoes it from the checkpoint.
            print("[streaming] stopped", flush=True)
            return
        # A query failed: exit non-zero so Docker restarts the job. The JVM
        # can hang on the way out (a RocksDB write stuck waiting for memory
        # kept it alive with every query stopped), so make sure it goes.
        kill_jvm_after(EXIT_TIMEOUT_SECONDS)
        raise
    finally:
        stop_background.set()


def kill_jvm_after(seconds):
    """Kill the JVM if it is still running `seconds` from now.

    The JVM started this Python process, so it is the parent. The killer runs
    in its own session, so it outlives this process. The container runs with
    an init process (`init: true`), so the JVM is not PID 1 and SIGKILL reaches it.
    """
    subprocess.Popen(
        ["sh", "-c", f"sleep {int(seconds)}; kill -9 {os.getppid()} 2>/dev/null"],
        start_new_session=True,
    )
    print(f"[streaming] a query failed; exiting (the JVM is killed if it is still up in {seconds} s)",
          flush=True)


def context_stopped(spark):
    try:
        return spark.sparkContext._jsc.sc().isStopped()
    except Exception:
        return True  # the JVM is already gone


if __name__ == "__main__":
    main()
