"""One Spark session for all the Spark tests, with Delta Lake switched on."""
import os

import pytest

DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"  # the version the job runs with


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pyspark_sql = pytest.importorskip("pyspark.sql")
    builder = (
        pyspark_sql.SparkSession.builder.master("local[1]").appName("pulse-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        # Delta Lake, for the maintenance tests. The jar comes from Maven Central
        # the first time, or from the Ivy cache in the Spark image.
        .config("spark.jars.packages", DELTA_PACKAGE)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    )
    if os.getenv("SPARK_IVY_DIR"):
        builder = builder.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
    session = builder.getOrCreate()
    yield session
    session.stop()
