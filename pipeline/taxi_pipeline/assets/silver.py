"""SILVER: typed, deduplicated, validated trips (Delta) + a quarantine table of rejected rows (Delta)."""

from dagster import AssetExecutionContext, BackfillPolicy, Failure, MaterializeResult, MetadataValue, asset
from pyspark import StorageLevel
from pyspark.sql import functions as F

from taxi_pipeline import lake, settings
from taxi_pipeline.assets.bronze import bronze_taxi_trips
from taxi_pipeline.ingestion.soda import bronze_marker_key
from taxi_pipeline.partitions import MONTHLY, windows_of_run
from taxi_pipeline.resources import S3Resource, SparkResource
from taxi_pipeline.transformations.cleaning import flag_trips, rules_catalog, split_valid_rejected
from taxi_pipeline.transformations.schema import RAW_SCHEMA


@asset(
    deps=[bronze_taxi_trips],
    partitions_def=MONTHLY,
    backfill_policy=BackfillPolicy.single_run(),
    group_name="silver",
    kinds={"spark", "delta"},
    description="Cleaned taxi trips: typed, deduplicated on trip_id, REJECT rules applied, FLAG rules recorded "
    "in quality_flags. Delta table partitioned by trip_date; each run atomically replaces its "
    "months. Rejected rows (with every failed rule) go to silver/taxi_trips_rejected.",
)
def silver_taxi_trips(context: AssetExecutionContext, spark: SparkResource, s3: S3Resource) -> MaterializeResult:
    session = spark.get_session()
    windows = windows_of_run(context)
    months = [w.label for w in windows]

    # Only complete bronze months are read (the manifest is written last, after the row-count check).
    missing = [w.label for w in windows if s3.read_json(settings.BRONZE_BUCKET, bronze_marker_key(w)) is None]
    if missing:
        raise Failure(f"bronze is incomplete for {missing}: materialize bronze_taxi_trips for these months first")

    raw = (
        session.read.option("header", "true")
        .option("multiLine", "true")  # quoted fields may contain newlines
        .option("escape", '"')
        .option("basePath", f"{settings.BRONZE_TRIPS_PATH}/")
        .schema(RAW_SCHEMA)
        .csv([f"{settings.BRONZE_TRIPS_PATH}/month={m}/" for m in months])
        .withColumnRenamed("month", "source_month")  # from the month=YYYY-MM folder
        .withColumn("_source_file", F.input_file_name())
    )

    flagged = flag_trips(raw).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        valid, rejected = split_valid_rejected(flagged)
        start, end = windows[0].start.isoformat(), windows[-1].end.isoformat()
        lake.replace_slice(
            valid.repartition("trip_date"),
            settings.SILVER_TRIPS_PATH,
            ["trip_date"],
            f"trip_date >= '{start}' AND trip_date < '{end}'",
        )
        lake.replace_slice(
            rejected.coalesce(1),
            settings.SILVER_REJECTED_PATH,
            ["source_month"],
            f"source_month IN {lake.sql_in(months)}",
        )

        outcome = F.coalesce(F.col("rejection_reason"), F.lit("valid"))
        by_month = {
            m: {r["outcome"]: r["count"] for r in rows}
            for m, rows in _group(flagged.groupBy("source_month", outcome.alias("outcome")).count().collect())
        }
        flags = {
            r["flag"]: r["count"]
            for r in flagged.filter(F.col("rejection_reason").isNull())
            .select(F.explode("quality_flags").alias("flag"))
            .groupBy("flag")
            .count()
            .collect()
        }
    finally:
        flagged.unpersist()

    totals: dict[str, int] = {}
    for counts in by_month.values():
        for k, v in counts.items():
            totals[k] = totals.get(k, 0) + v
    raw_rows = sum(totals.values())
    valid_rows = totals.pop("valid", 0)
    context.log.info(f"silver {months}: {valid_rows}/{raw_rows} valid, rejected {totals}, flags {flags}")
    return MaterializeResult(
        metadata={
            "months": MetadataValue.json(months),
            "raw_rows": raw_rows,
            "valid_rows": valid_rows,
            "rejected_rows": raw_rows - valid_rows,
            "rejection_rate": round((raw_rows - valid_rows) / raw_rows, 4) if raw_rows else 0.0,
            "rejections_by_reason": MetadataValue.json(totals),
            "flags": MetadataValue.json(flags),
            "outcomes_by_month": MetadataValue.json(by_month),
            "rules": MetadataValue.md(_rules_markdown()),
            "delta_version": lake.version(session, settings.SILVER_TRIPS_PATH),
            "location": MetadataValue.path(settings.SILVER_TRIPS_PATH.replace("s3a://", "s3://")),
        }
    )


def _group(rows):
    grouped: dict[str, list] = {}
    for r in rows:
        grouped.setdefault(r["source_month"], []).append(r)
    return sorted(grouped.items())


def _rules_markdown() -> str:
    lines = ["| rule | action | description |", "| --- | --- | --- |"]
    lines += [f"| {r['rule']} | {r['action']} | {r['description']} |" for r in rules_catalog()]
    return "\n".join(lines)
