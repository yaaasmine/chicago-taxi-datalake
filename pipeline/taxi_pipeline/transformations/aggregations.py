"""Silver -> Gold: business aggregates for the BI team.

Distance-based averages (miles, speed) only use trips whose distance is reliable
(`is_distance_reliable`, i.e. not flagged zero_distance / speed_outlier); every
other metric uses all valid trips.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from taxi_pipeline.transformations.reference import UNKNOWN_ZONE

DAY_NAMES = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}


def _money(col: Column) -> Column:
    return F.round(col, 2)


def _reliable_avg(col: str) -> Column:
    return F.round(F.avg(F.when(F.col("is_distance_reliable"), F.col(col))), 2)


def daily_kpis(trips: DataFrame) -> DataFrame:
    """One row per day: volume, revenue, average duration/distance/speed, tip rate."""
    return (
        trips.groupBy("trip_date")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("taxi_id").alias("active_taxis"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            _money(F.sum("fare")).alias("total_fare"),
            _money(F.sum("tips")).alias("total_tips"),
            _money(F.avg("trip_total")).alias("avg_trip_total"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            _reliable_avg("trip_miles").alias("avg_miles"),
            _reliable_avg("speed_mph").alias("avg_speed_mph"),
            F.round(F.sum("tips") / F.sum("fare"), 4).alias("tip_rate"),
            F.sum((F.size("quality_flags") > 0).cast("int")).alias("flagged_trips"),
        )
        .orderBy("trip_date")
    )


def pickup_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Pickup community areas ranked by number of trips (joined to the zone names)."""
    agg = trips.groupBy(F.col("pickup_community_area").alias("community_area")).agg(
        F.count("*").alias("trips"),
        _money(F.sum("trip_total")).alias("total_revenue"),
        _money(F.avg("trip_total")).alias("avg_trip_total"),
        F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        _reliable_avg("trip_miles").alias("avg_miles"),
    )
    total = Window.partitionBy()
    return (
        agg.join(F.broadcast(zones), on="community_area", how="left")
        .withColumn("zone_name", F.coalesce("zone_name", F.lit(UNKNOWN_ZONE)))
        .withColumn("share_of_trips", F.round(F.col("trips") / F.sum("trips").over(total), 4))
        .withColumn("rank", F.dense_rank().over(Window.orderBy(F.desc("trips"))))
        .select(
            "rank",
            "community_area",
            "zone_name",
            "trips",
            "share_of_trips",
            "total_revenue",
            "avg_trip_total",
            "avg_duration_min",
            "avg_miles",
        )
        .orderBy("rank", "community_area")
    )


def hourly_demand(trips: DataFrame) -> DataFrame:
    """Day-of-week x hour heatmap of demand."""
    day_name = F.create_map(*[x for k, v in DAY_NAMES.items() for x in (F.lit(k), F.lit(v))])
    return (
        trips.groupBy("day_of_week", "trip_hour")
        .agg(
            F.count("*").alias("trips"),
            _money(F.avg("trip_total")).alias("avg_trip_total"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        )
        .withColumn("day_name", day_name[F.col("day_of_week")])
        .select("day_of_week", "day_name", "trip_hour", "trips", "avg_trip_total", "avg_duration_min")
        .orderBy("day_of_week", "trip_hour")
    )


def payment_types(trips: DataFrame) -> DataFrame:
    """Revenue and tipping behaviour per payment type.

    Cash tips are not recorded by the meter, so the tip rate is only meaningful per payment
    type (it is ~0 for cash by construction): this is why it is reported here and not globally.
    """
    return (
        trips.groupBy(F.coalesce("payment_type", F.lit("Unknown")).alias("payment_type"))
        .agg(
            F.count("*").alias("trips"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            _money(F.avg("trip_total")).alias("avg_trip_total"),
            _money(F.avg("tips")).alias("avg_tip"),
            F.round(F.sum("tips") / F.sum("fare"), 4).alias("tip_rate"),
            F.round(F.avg((F.col("tips") > 0).cast("double")), 4).alias("share_of_trips_with_tip"),
        )
        .withColumn("share_of_trips", F.round(F.col("trips") / F.sum("trips").over(Window.partitionBy()), 4))
        .orderBy(F.desc("trips"))
    )


def companies(trips: DataFrame) -> DataFrame:
    """Taxi companies ranked by number of trips."""
    return (
        trips.groupBy(F.coalesce("company", F.lit("Unknown")).alias("company"))
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("taxi_id").alias("taxis"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            _money(F.avg("trip_total")).alias("avg_trip_total"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.sum("tips") / F.sum("fare"), 4).alias("tip_rate"),
        )
        .withColumn("trips_per_taxi", F.round(F.col("trips") / F.col("taxis"), 1))
        .withColumn("share_of_trips", F.round(F.col("trips") / F.sum("trips").over(Window.partitionBy()), 4))
        .withColumn("rank", F.dense_rank().over(Window.orderBy(F.desc("trips"))))
        .select(
            "rank",
            "company",
            "trips",
            "share_of_trips",
            "taxis",
            "trips_per_taxi",
            "total_revenue",
            "avg_trip_total",
            "avg_duration_min",
            "tip_rate",
        )
        .orderBy("rank", "company")
    )


def data_quality(trips: DataFrame, rejected: DataFrame) -> DataFrame:
    """Data quality report per bronze month, in long format (one row per month x outcome x rule).

    category = KEPT (valid rows), REJECT (rows quarantined, by primary reason)
               or FLAG (valid rows carrying a flag; a row can carry several flags).
    KEPT + REJECT rows add up to the bronze row count of the month.
    """

    def counted(df: DataFrame, category: str) -> DataFrame:
        return (
            df.groupBy("source_month", "rule")
            .agg(F.count("*").alias("rows"))
            .select("source_month", F.lit(category).alias("category"), "rule", "rows")
        )

    kept = counted(trips.withColumn("rule", F.lit("valid")), "KEPT")
    rejects = counted(rejected.withColumn("rule", F.col("rejection_reason")), "REJECT")
    flags = counted(trips.select("source_month", F.explode("quality_flags").alias("rule")), "FLAG")

    report = kept.unionByName(rejects).unionByName(flags)
    month_total = F.sum(F.when(F.col("category") != "FLAG", F.col("rows"))).over(Window.partitionBy("source_month"))
    return report.withColumn("share_of_month", F.round(F.col("rows") / month_total, 6)).orderBy(
        "source_month", "category", F.desc("rows")
    )
