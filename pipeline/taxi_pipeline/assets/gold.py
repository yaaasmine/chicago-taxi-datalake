"""GOLD: BI-ready aggregate tables, one Delta table per KPI in s3://gold/<table>/.

Gold tables are small and recomputed from the whole silver layer on each run, so they
always cover every month present in silver (a re-processed month updates every KPI).
"""

from collections.abc import Callable

from dagster import AssetExecutionContext, AssetsDefinition, MaterializeResult, MetadataValue, asset
from pyspark.sql import DataFrame, SparkSession

from taxi_pipeline import lake, settings
from taxi_pipeline.assets.silver import silver_taxi_trips
from taxi_pipeline.resources import SparkResource
from taxi_pipeline.transformations import aggregations
from taxi_pipeline.transformations.reference import community_areas_df

PREVIEW_ROWS = 10

Builder = Callable[[SparkSession, DataFrame, DataFrame], DataFrame]  # (spark, trips, rejected) -> table


def _markdown_preview(df: DataFrame, n: int = PREVIEW_ROWS) -> str:
    rows = df.limit(n).collect()
    header = "| " + " | ".join(df.columns) + " |"
    sep = "| " + " | ".join("---" for _ in df.columns) + " |"
    body = ["| " + " | ".join(str(v) for v in row) + " |" for row in rows]
    return "\n".join([header, sep, *body])


def _gold_asset(table: str, description: str, build: Builder) -> AssetsDefinition:
    @asset(
        name=f"gold_{table}",
        deps=[silver_taxi_trips],
        group_name="gold",
        kinds={"spark", "delta"},
        description=description,
    )
    def _asset(context: AssetExecutionContext, spark: SparkResource) -> MaterializeResult:
        session = spark.get_session()
        trips = lake.read(session, settings.SILVER_TRIPS_PATH)
        rejected = lake.read(session, settings.SILVER_REJECTED_PATH)
        path = settings.gold_path(table)
        # A single file per table: trivial to consume from BI tools.
        lake.overwrite(build(session, trips, rejected).coalesce(1), path)

        written = lake.read(session, path)
        return MaterializeResult(
            metadata={
                "row_count": written.count(),
                "columns": MetadataValue.json(written.columns),
                "preview": MetadataValue.md(_markdown_preview(written)),
                "delta_version": lake.version(session, path),
                "location": MetadataValue.path(path.replace("s3a://", "s3://")),
            }
        )

    return _asset


gold_daily_kpis = _gold_asset(
    "daily_kpis",
    "Per day: trips, active taxis, revenue, average duration, distance and speed, tip rate, flagged trips.",
    lambda spark, trips, rejected: aggregations.daily_kpis(trips),
)

gold_pickup_zones = _gold_asset(
    "pickup_zones",
    "Pickup community areas ranked by number of trips, with revenue and average duration.",
    lambda spark, trips, rejected: aggregations.pickup_zones(trips, community_areas_df(spark)),
)

gold_hourly_demand = _gold_asset(
    "hourly_demand",
    "Demand heatmap: trips and averages by day of week and hour of day.",
    lambda spark, trips, rejected: aggregations.hourly_demand(trips),
)

gold_payment_types = _gold_asset(
    "payment_types",
    "Trips, revenue and tipping behaviour by payment type.",
    lambda spark, trips, rejected: aggregations.payment_types(trips),
)

gold_companies = _gold_asset(
    "companies",
    "Taxi companies ranked by trips: fleet size, trips per taxi, revenue, tip rate.",
    lambda spark, trips, rejected: aggregations.companies(trips),
)

gold_data_quality = _gold_asset(
    "data_quality",
    "Data quality report per month: kept rows, rejected rows by reason, flagged rows by flag.",
    lambda spark, trips, rejected: aggregations.data_quality(trips, rejected),
)

GOLD_ASSETS = [
    gold_daily_kpis,
    gold_pickup_zones,
    gold_hourly_demand,
    gold_payment_types,
    gold_companies,
    gold_data_quality,
]
