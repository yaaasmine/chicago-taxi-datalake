import glob
import os
import sys

import pyspark
import pytest
from pyspark.sql import SparkSession

from taxi_pipeline.transformations.schema import RAW_COLUMNS

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def _delta_jars_bundled() -> bool:
    """True in the Docker image, where the Delta jars sit next to PySpark's own."""
    return bool(glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "delta-spark_*.jar")))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("taxi-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    if not _delta_jars_bundled():  # e.g. CI: fetch the Delta jars matching the delta-spark package
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(builder)
    session = builder.getOrCreate()
    yield session
    session.stop()


def raw_row(**overrides):
    """A valid raw (all-string) trip, as returned by the SODA CSV export."""
    row = {c: None for c in RAW_COLUMNS}
    row.update(
        trip_id="t1",
        taxi_id="taxi-a",
        trip_start_timestamp="2023-01-01T10:00:00.000",
        trip_end_timestamp="2023-01-01T10:15:00.000",
        trip_seconds="900",
        trip_miles="3.5",
        pickup_community_area="8",
        dropoff_community_area="32",
        fare="12.25",
        tips="2.00",
        tolls="0",
        extras="1",
        trip_total="15.25",
        payment_type="Credit Card",
        company="Flash Cab",
    )
    row.update(overrides)
    return row


@pytest.fixture
def make_raw(spark):
    from pyspark.sql.types import StringType, StructField, StructType

    from taxi_pipeline.transformations.schema import RAW_SCHEMA

    # A raw row as read from bronze, plus the month folder and source file Spark adds at read time.
    schema = StructType(
        RAW_SCHEMA.fields + [StructField("source_month", StringType()), StructField("_source_file", StringType())]
    )

    def _make(rows, source_month="2023-01"):
        data = [tuple(r[c] for c in RAW_COLUMNS) + (source_month, f"file-{i}") for i, r in enumerate(rows)]
        return spark.createDataFrame(data, schema=schema)

    return _make
