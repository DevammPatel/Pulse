FROM apache/spark:3.5.8-python3

USER root
WORKDIR /opt/jobs

# Kafka source, Delta Lake and the S3A filesystem. The versions go with Spark
# 3.5.8: the Kafka source matches Spark exactly, Delta 3.3 is built for Spark
# 3.5.3 and later, and hadoop-aws must match the Hadoop 3.3.4 that Spark ships.
#
# Spark 3.5.1 is not enough: its RocksDB state store could load the wrong
# version of a state file (SPARK-47036, fixed in 3.5.2), which failed the
# candle query with "Mismatch in unique ID on table file".
ENV IVY_JARS="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.2,org.apache.hadoop:hadoop-aws:3.3.4"

# Run an empty job at build time so the jars land in the Ivy cache used at
# runtime. It comes before the COPY, so editing the job doesn't download them again.
RUN touch /tmp/noop.py \
    && /opt/spark/bin/spark-submit \
    --packages "$IVY_JARS" \
    --conf spark.jars.ivy=/opt/ivy \
    /tmp/noop.py \
    && rm -rf /tmp/noop.py /tmp/spark-*

COPY jobs/ .

# glibc gives every thread its own memory pool and rarely hands the memory
# back. Two pools keep the JVM's memory outside the heap from creeping up.
ENV MALLOC_ARENA_MAX=2

# `exec` makes Spark the container's main process, so `docker stop` reaches it
# and it shuts down and deletes its temp folders. The rm clears the ones a
# crash or an out-of-memory kill left behind.
CMD rm -rf /tmp/spark-* /tmp/blockmgr-* \
    && exec /opt/spark/bin/spark-submit \
    --master "local[${SPARK_CORES:-2}]" \
    --driver-memory "${SPARK_DRIVER_MEMORY:-768m}" \
    --packages "$IVY_JARS" \
    --conf spark.jars.ivy=/opt/ivy \
    /opt/jobs/spark_streaming_job.py
