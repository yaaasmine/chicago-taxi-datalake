"""Central configuration, read from environment variables (see .env.example)."""

import os


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name, "").strip()
    return int(value) if value else default


# --- Object storage (MinIO / S3) -------------------------------------------
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"
GOLD_BUCKET = "gold"
DATALAKE_BUCKETS = (BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET)

# Bronze: s3://bronze/taxi_trips/month=YYYY-MM/page-00000.csv (+ _SUCCESS manifest)
BRONZE_TRIPS_PREFIX = "taxi_trips"
BRONZE_TRIPS_PATH = f"s3a://{BRONZE_BUCKET}/{BRONZE_TRIPS_PREFIX}"
# Silver / gold: Delta Lake tables
SILVER_TRIPS_PATH = f"s3a://{SILVER_BUCKET}/taxi_trips"
SILVER_REJECTED_PATH = f"s3a://{SILVER_BUCKET}/taxi_trips_rejected"


def gold_path(table: str) -> str:
    return f"s3a://{GOLD_BUCKET}/{table}"


# --- Ingestion (SODA API) ----------------------------------------------------
SODA_URL = "https://data.cityofchicago.org/resource/wrvz-psew.csv"
SODA_APP_TOKEN = os.getenv("SODA_APP_TOKEN") or None

# Period covered by the monthly partitions: [INGEST_START_DATE, INGEST_END_DATE) -> Q1 2023.
# Both dates must be the first day of a month.
INGEST_START_DATE = os.getenv("INGEST_START_DATE", "2023-01-01")
INGEST_END_DATE = os.getenv("INGEST_END_DATE", "2023-04-01")
INGEST_PAGE_SIZE = _env_int("INGEST_PAGE_SIZE", 50_000)
# 0 = full months. Useful for a quick demo run (e.g. 100000).
INGEST_MAX_ROWS_PER_MONTH = _env_int("INGEST_MAX_ROWS_PER_MONTH", 0)
# Months downloaded concurrently (the API is slow, ~30 s per 50k-row page).
INGEST_PARALLEL_MONTHS = _env_int("INGEST_PARALLEL_MONTHS", 3)

# --- Spark -------------------------------------------------------------------
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "3g")
SPARK_SHUFFLE_PARTITIONS = _env_int("SPARK_SHUFFLE_PARTITIONS", 16)
