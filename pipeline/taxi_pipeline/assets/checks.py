"""Data quality checks, run automatically after the assets they target.

They check the layers against each other, not only each layer on its own:
    API count == bronze rows == silver valid + silver rejected == gold totals
Checks marked `blocking` stop the downstream assets of the run when they fail
(e.g. gold is not rebuilt from a silver table that lost rows).
"""

import hashlib
import json

from dagster import (
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetsDefinition,
    MetadataValue,
    asset_check,
)
from pyspark.sql import functions as F

from taxi_pipeline import lake, settings
from taxi_pipeline.assets.bronze import bronze_taxi_trips
from taxi_pipeline.assets.gold import (
    gold_companies,
    gold_daily_kpis,
    gold_data_quality,
    gold_hourly_demand,
    gold_payment_types,
    gold_pickup_zones,
)
from taxi_pipeline.assets.silver import silver_taxi_trips
from taxi_pipeline.ingestion.soda import MANIFEST_VERSION, expected_rows
from taxi_pipeline.resources import S3Resource, SparkResource
from taxi_pipeline.transformations.reconcile import count_mismatches, duplicated_keys, within_tolerance

MAX_REJECTION_RATE = 0.05


def _bronze_manifests(s3: S3Resource) -> dict[str, dict]:
    """{month: manifest} for every bronze month closed by a _SUCCESS manifest."""
    manifests = {}
    for key in s3.list_keys(settings.BRONZE_BUCKET, f"{settings.BRONZE_TRIPS_PREFIX}/"):
        if key.endswith("/_SUCCESS"):
            month = key.split("month=")[1].split("/")[0]
            manifests[month] = json.loads(s3.get_bytes(settings.BRONZE_BUCKET, key))
    return manifests


def _manifest_issues(s3: S3Resource, month: str, manifest: dict) -> list[str]:
    if manifest.get("manifest_version") != MANIFEST_VERSION:
        return [f"manifest version {manifest.get('manifest_version')} != {MANIFEST_VERSION}"]
    if manifest["rows"] != expected_rows(manifest["source_rows"], manifest["max_rows_per_month"]):
        return [f"rows {manifest['rows']} != API count {manifest['source_rows']}"]

    issues = []
    listed = {p["key"]: p for p in manifest["pages"]}
    prefix = f"{settings.BRONZE_TRIPS_PREFIX}/month={month}/"
    stored = {k for k in s3.list_keys(settings.BRONZE_BUCKET, prefix) if not k.endswith("/_SUCCESS")}
    if stored != set(listed):
        issues.append(
            f"files differ from manifest: extra={sorted(stored - set(listed))}, missing={sorted(set(listed) - stored)}"
        )
    for key in sorted(stored & set(listed)):
        if hashlib.sha256(s3.get_bytes(settings.BRONZE_BUCKET, key)).hexdigest() != listed[key]["sha256"]:
            issues.append(f"checksum mismatch: {key}")
    if sum(p["rows"] for p in manifest["pages"]) != manifest["rows"]:
        issues.append("page row counts do not add up to the month total")
    return issues


# --- Bronze -----------------------------------------------------------------------------------


@asset_check(
    asset=bronze_taxi_trips,
    blocking=True,
    description="Every bronze month matches the API row count, and every page matches the "
    "SHA-256 and row count recorded in its manifest (no missing, extra or altered file).",
)
def bronze_manifest_integrity(s3: S3Resource) -> AssetCheckResult:
    manifests = _bronze_manifests(s3)
    problems = {month: issues for month, m in sorted(manifests.items()) if (issues := _manifest_issues(s3, month, m))}
    return AssetCheckResult(
        passed=bool(manifests) and not problems,
        metadata={
            "months": MetadataValue.json(
                {k: {"rows": v.get("rows"), "api_rows": v.get("source_rows")} for k, v in sorted(manifests.items())}
            ),
            "problems": MetadataValue.json(problems),
        },
    )


# --- Silver -----------------------------------------------------------------------------------


@asset_check(
    asset=silver_taxi_trips,
    blocking=True,
    description="Nothing is lost or duplicated: for every month, bronze rows == silver rows + rejected rows.",
)
def silver_reconciles_with_bronze(spark: SparkResource, s3: S3Resource) -> AssetCheckResult:
    session = spark.get_session()
    bronze = {m: v["rows"] for m, v in _bronze_manifests(s3).items()}

    def per_month(path: str) -> dict[str, int]:
        rows = lake.read(session, path).groupBy("source_month").count().collect()
        return {r["source_month"]: r["count"] for r in rows}

    valid, rejected = per_month(settings.SILVER_TRIPS_PATH), per_month(settings.SILVER_REJECTED_PATH)
    silver_months = set(valid) | set(rejected)
    silver = {m: valid.get(m, 0) + rejected.get(m, 0) for m in silver_months}
    mismatches = count_mismatches(bronze, silver, keys=silver_months)
    return AssetCheckResult(
        passed=bool(silver_months) and not mismatches,
        metadata={
            "by_month": MetadataValue.json(
                {
                    m: {"bronze": bronze.get(m), "silver": valid.get(m, 0), "rejected": rejected.get(m, 0)}
                    for m in sorted(silver_months)
                }
            ),
            "mismatches": MetadataValue.json(mismatches),
        },
    )


@asset_check(asset=silver_taxi_trips, blocking=True, description="trip_id is never NULL and unique in silver.")
def silver_trip_id_unique(spark: SparkResource) -> AssetCheckResult:
    trips = lake.read(spark.get_session(), settings.SILVER_TRIPS_PATH)
    stats = trips.agg(
        F.count("*").alias("rows"),
        F.countDistinct("trip_id").alias("distinct_ids"),
        F.sum(F.col("trip_id").isNull().cast("int")).alias("null_ids"),
    ).first()
    null_ids = stats["null_ids"] or 0
    return AssetCheckResult(
        passed=stats["rows"] > 0 and stats["rows"] == stats["distinct_ids"] and null_ids == 0,
        metadata={"rows": stats["rows"], "distinct_ids": stats["distinct_ids"], "null_ids": null_ids},
    )


@asset_check(asset=silver_taxi_trips, blocking=True, description="The REJECT rules hold on every silver row.")
def silver_business_rules(spark: SparkResource) -> AssetCheckResult:
    trips = lake.read(spark.get_session(), settings.SILVER_TRIPS_PATH)
    violations = trips.filter(
        (F.col("trip_seconds") <= 0)
        | (F.col("trip_miles") < 0)
        | (F.col("fare") < 0)
        | (F.col("trip_total") < 0)
        | (F.col("trip_end_timestamp") < F.col("trip_start_timestamp"))
        | F.col("trip_start_timestamp").isNull()
    ).count()
    return AssetCheckResult(passed=violations == 0, metadata={"violations": violations})


@asset_check(
    asset=silver_taxi_trips,
    description=f"Less than {MAX_REJECTION_RATE:.0%} of raw rows are rejected (a spike usually "
    "means the source format changed).",
)
def silver_rejection_rate(spark: SparkResource) -> AssetCheckResult:
    session = spark.get_session()
    valid = lake.read(session, settings.SILVER_TRIPS_PATH).count()
    rejected = lake.read(session, settings.SILVER_REJECTED_PATH).count()
    rate = rejected / (valid + rejected) if (valid + rejected) else 1.0
    return AssetCheckResult(
        passed=rate < MAX_REJECTION_RATE,
        severity=AssetCheckSeverity.WARN,
        metadata={"valid": valid, "rejected": rejected, "rejection_rate": round(rate, 4)},
    )


# --- Gold -------------------------------------------------------------------------------------


def _gold_reconciles_with_silver(
    asset_def: AssetsDefinition, table: str, revenue_col: str | None = "total_revenue"
) -> AssetChecksDefinition:
    """SUM(trips) (and SUM(revenue)) of a gold table == the silver totals."""
    what = "SUM(trips) and SUM(revenue)" if revenue_col else "SUM(trips)"

    @asset_check(
        asset=asset_def,
        name=f"gold_{table}_reconciles_with_silver",
        description=f"{what} of gold.{table} equal the silver totals (each valid trip counted once).",
    )
    def _check(spark: SparkResource) -> AssetCheckResult:
        session = spark.get_session()
        silver = (
            lake.read(session, settings.SILVER_TRIPS_PATH)
            .agg(F.count("*").alias("trips"), F.sum("trip_total").alias("revenue"))
            .first()
        )
        aggs = [F.sum("trips").alias("trips"), F.count("*").alias("rows")]
        if revenue_col:
            aggs.append(F.sum(revenue_col).alias("revenue"))
        gold = lake.read(session, settings.gold_path(table)).agg(*aggs).first()

        metadata = {"silver_trips": silver["trips"], "gold_trips": gold["trips"]}
        passed = gold["trips"] == silver["trips"]
        if revenue_col:
            # Each gold row rounds its revenue to the cent: allow half a cent of drift per row.
            tolerance = 0.005 * gold["rows"] + 0.01
            passed = passed and within_tolerance(gold["revenue"], silver["revenue"], tolerance)
            metadata.update(
                silver_revenue=round(silver["revenue"] or 0, 2), gold_revenue=round(gold["revenue"] or 0, 2)
            )
        return AssetCheckResult(passed=passed, metadata=metadata)

    return _check


def _gold_unique_grain(asset_def: AssetsDefinition, table: str, keys: list[str]) -> AssetChecksDefinition:
    """One row per grain key: a duplicated key would double count in any BI sum."""

    @asset_check(
        asset=asset_def,
        name=f"gold_{table}_unique_grain",
        description=f"gold.{table} has exactly one row per ({', '.join(keys)}).",
    )
    def _check(spark: SparkResource) -> AssetCheckResult:
        table_df = lake.read(spark.get_session(), settings.gold_path(table))
        duplicates = duplicated_keys(table_df, keys)
        return AssetCheckResult(
            passed=duplicates == 0,
            metadata={"grain": ", ".join(keys), "duplicated_keys": duplicates},
        )

    return _check


# grain of each gold table
GOLD_GRAINS = [
    (gold_daily_kpis, "daily_kpis", ["trip_date"]),
    (gold_pickup_zones, "pickup_zones", ["community_area"]),
    (gold_hourly_demand, "hourly_demand", ["day_of_week", "trip_hour"]),
    (gold_payment_types, "payment_types", ["payment_type"]),
    (gold_companies, "companies", ["company"]),
    (gold_data_quality, "data_quality", ["source_month", "category", "rule"]),
]


@asset_check(asset=gold_daily_kpis, description="No missing day between the first and last date.")
def gold_daily_kpis_no_gaps(spark: SparkResource) -> AssetCheckResult:
    kpis = lake.read(spark.get_session(), settings.gold_path("daily_kpis"))
    stats = kpis.agg(
        F.min("trip_date").alias("first"), F.max("trip_date").alias("last"), F.count("*").alias("days")
    ).first()
    if not stats["days"]:
        return AssetCheckResult(passed=False, metadata={"days": 0})
    expected = (stats["last"] - stats["first"]).days + 1
    return AssetCheckResult(
        passed=stats["days"] == expected,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "first_day": str(stats["first"]),
            "last_day": str(stats["last"]),
            "days": stats["days"],
            "expected_days": expected,
        },
    )


@asset_check(
    asset=gold_data_quality, description="For every month, KEPT + REJECT rows of the quality report == bronze rows."
)
def gold_data_quality_reconciles_with_bronze(spark: SparkResource, s3: S3Resource) -> AssetCheckResult:
    report = lake.read(spark.get_session(), settings.gold_path("data_quality"))
    rows = report.filter(F.col("category") != "FLAG").groupBy("source_month").agg(F.sum("rows").alias("rows"))
    gold = {r["source_month"]: r["rows"] for r in rows.collect()}
    bronze = {m: v["rows"] for m, v in _bronze_manifests(s3).items()}
    mismatches = count_mismatches(bronze, gold, keys=set(gold))
    return AssetCheckResult(
        passed=bool(gold) and not mismatches,
        metadata={"months": len(gold), "mismatches": MetadataValue.json(mismatches)},
    )


ALL_CHECKS = [
    bronze_manifest_integrity,
    silver_reconciles_with_bronze,
    silver_trip_id_unique,
    silver_business_rules,
    silver_rejection_rate,
    gold_daily_kpis_no_gaps,
    _gold_reconciles_with_silver(gold_daily_kpis, "daily_kpis"),
    _gold_reconciles_with_silver(gold_pickup_zones, "pickup_zones"),
    _gold_reconciles_with_silver(gold_hourly_demand, "hourly_demand", revenue_col=None),
    _gold_reconciles_with_silver(gold_payment_types, "payment_types"),
    _gold_reconciles_with_silver(gold_companies, "companies"),
    gold_data_quality_reconciles_with_bronze,
    *[_gold_unique_grain(asset_def, table, keys) for asset_def, table, keys in GOLD_GRAINS],
]
