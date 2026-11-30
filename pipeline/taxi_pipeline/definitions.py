"""Dagster entry point: assets, checks, job, schedule and resources."""

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    EnvVar,
    build_schedule_from_partitioned_job,
    define_asset_job,
    in_process_executor,
)

from taxi_pipeline import settings
from taxi_pipeline.assets.bronze import bronze_taxi_trips
from taxi_pipeline.assets.checks import ALL_CHECKS
from taxi_pipeline.assets.gold import GOLD_ASSETS
from taxi_pipeline.assets.silver import silver_taxi_trips
from taxi_pipeline.partitions import MONTHLY
from taxi_pipeline.resources import S3Resource, SparkResource

# bronze -> silver (monthly partitions) -> gold (whole period), with every quality check.
# One run can cover one month or a range of months (single-run backfill).
taxi_trips_pipeline = define_asset_job(
    name="taxi_trips_pipeline",
    selection=AssetSelection.all(),
    partitions_def=MONTHLY,
    description="SODA API -> bronze (raw CSV) -> silver (clean, Delta) -> gold (KPIs, Delta), "
    "for one month or a range of months.",
)

# Processes the previous month at the start of each month. Stopped by default: the source
# dataset (2013-2023) is frozen, but this is how the pipeline would run in production.
monthly_refresh = build_schedule_from_partitioned_job(
    taxi_trips_pipeline,
    hour_of_day=3,
    default_status=DefaultScheduleStatus.STOPPED,
)

defs = Definitions(
    assets=[bronze_taxi_trips, silver_taxi_trips, *GOLD_ASSETS],
    asset_checks=ALL_CHECKS,
    jobs=[taxi_trips_pipeline],
    schedules=[monthly_refresh],
    resources={
        "s3": S3Resource(
            endpoint_url=settings.S3_ENDPOINT,
            access_key=EnvVar("S3_ACCESS_KEY"),
            secret_key=EnvVar("S3_SECRET_KEY"),
        ),
        "spark": SparkResource(
            s3_endpoint=settings.S3_ENDPOINT,
            s3_access_key=EnvVar("S3_ACCESS_KEY"),
            s3_secret_key=EnvVar("S3_SECRET_KEY"),
        ),
    },
    # One process per run, so all Spark steps share a single SparkSession / JVM.
    executor=in_process_executor,
)
