"""Bronze -> Silver: typing, deduplication, validation and enrichment of trips.

Data quality is driven by two declarative rule lists:

  * REJECT rules: the row is unusable. It goes to the quarantine table
    (silver.taxi_trips_rejected) with *every* rule it fails (`rejection_reasons`)
    and the first one as `rejection_reason`.
  * FLAG rules: the row is kept, but a field is suspicious. The rule names are
    stored in `quality_flags`, and the gold layer leaves flagged values out of the
    averages they would distort (e.g. zero-mile trips in the average distance).

Every raw row ends up in exactly one of the two silver tables, so nothing is
silently dropped: bronze rows = silver rows + rejected rows (checked by Dagster).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Business bounds (documented in the README). Values outside them are meter errors.
MAX_TRIP_SECONDS = 6 * 3600  # 6 hours
MAX_TRIP_MILES = 200.0
MAX_TRIP_TOTAL = 1_000.0  # USD
MAX_SPEED_MPH = 80.0  # above this, the distance or the duration is wrong
TOTAL_TOLERANCE = 1.0  # USD, fare + tips + tolls + extras vs trip_total

SODA_TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"

DOUBLE_COLUMNS = [
    "trip_miles",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "pickup_centroid_latitude",
    "pickup_centroid_longitude",
    "dropoff_centroid_latitude",
    "dropoff_centroid_longitude",
]


@dataclass(frozen=True)
class Rule:
    name: str
    condition: Column  # True = the rule is violated
    description: str


def _parse_ts(col: str) -> Column:
    return F.coalesce(F.to_timestamp(F.col(col), SODA_TS_FORMAT), F.to_timestamp(F.col(col)))


def _clean_text(col: str) -> Column:
    trimmed = F.trim(F.col(col))
    return F.when(trimmed == "", None).otherwise(trimmed)


def _typed_columns() -> dict[str, Column]:
    """Non-text columns and how they are parsed from the raw strings."""
    typed = {
        "trip_start_timestamp": _parse_ts("trip_start_timestamp"),
        "trip_end_timestamp": _parse_ts("trip_end_timestamp"),
        "trip_seconds": F.col("trip_seconds").cast("double").cast("int"),
        "pickup_community_area": F.col("pickup_community_area").cast("double").cast("int"),
        "dropoff_community_area": F.col("dropoff_community_area").cast("double").cast("int"),
    }
    typed.update({c: F.col(c).cast("double") for c in DOUBLE_COLUMNS})
    return typed


def cast_raw(raw: DataFrame) -> DataFrame:
    """Cast raw string columns to proper types.

    Spark turns a value it cannot parse into NULL without complaining, so `_unparseable`
    keeps the names of the columns where a non-empty raw value was lost that way.
    The `unparseable_value` rule then rejects the row instead of letting a NULL slip through.
    """
    typed = _typed_columns()
    parsed = raw.select(
        _clean_text("trip_id").alias("trip_id"),
        _clean_text("taxi_id").alias("taxi_id"),
        typed["trip_start_timestamp"].alias("trip_start_timestamp"),
        typed["trip_end_timestamp"].alias("trip_end_timestamp"),
        typed["trip_seconds"].alias("trip_seconds"),
        *[typed[c].alias(c) for c in DOUBLE_COLUMNS],
        _clean_text("pickup_census_tract").alias("pickup_census_tract"),
        _clean_text("dropoff_census_tract").alias("dropoff_census_tract"),
        typed["pickup_community_area"].alias("pickup_community_area"),
        typed["dropoff_community_area"].alias("dropoff_community_area"),
        _clean_text("payment_type").alias("payment_type"),
        _clean_text("company").alias("company"),
        # lineage: bronze month folder and file the row comes from
        F.col("source_month"),
        F.col("_source_file"),
        # raw values kept for a moment, to spot the ones the cast turned into NULL
        *[F.col(c).alias(f"_raw_{c}") for c in typed],
    )
    # Compare with the parsed columns instead of parsing twice: cheaper, and a much
    # smaller generated plan (Spark compiles every plan before running it).
    lost = [F.when((F.trim(F.col(f"_raw_{c}")) != "") & F.col(c).isNull(), F.lit(c)) for c in typed]
    return parsed.withColumn("_unparseable", F.array_compact(F.array(*lost))).drop(*[f"_raw_{c}" for c in typed])


def _speed_mph() -> Column:
    return F.col("trip_miles") / (F.col("trip_seconds") / 3600.0)


def reject_rules() -> list[Rule]:
    """Rules evaluated on typed rows. Expects `_dup_rank` (1 = kept occurrence of a trip_id)."""
    c = F.col
    return [
        Rule("missing_trip_id", c("trip_id").isNull(), "No trip identifier"),
        Rule(
            "duplicate_trip_id",
            c("trip_id").isNotNull() & (c("_dup_rank") > 1),
            "Another row with the same trip_id was kept",
        ),
        Rule("missing_start_timestamp", c("trip_start_timestamp").isNull(), "Start timestamp missing or unparseable"),
        Rule(
            "unparseable_value",
            F.size(c("_unparseable")) > 0,
            "A numeric or timestamp field holds a value that cannot be parsed",
        ),
        Rule("end_before_start", c("trip_end_timestamp") < c("trip_start_timestamp"), "Trip ends before it starts"),
        Rule(
            "invalid_duration",
            c("trip_seconds").isNull() | (c("trip_seconds") <= 0) | (c("trip_seconds") > MAX_TRIP_SECONDS),
            f"trip_seconds missing, <= 0 or > {MAX_TRIP_SECONDS}",
        ),
        Rule(
            "invalid_distance",
            c("trip_miles").isNull() | (c("trip_miles") < 0) | (c("trip_miles") > MAX_TRIP_MILES),
            f"trip_miles missing, < 0 or > {MAX_TRIP_MILES:g}",
        ),
        Rule(
            "invalid_amount",
            c("fare").isNull()
            | (c("fare") < 0)
            | (c("tips") < 0)
            | c("trip_total").isNull()
            | (c("trip_total") < 0)
            | (c("trip_total") > MAX_TRIP_TOTAL),
            f"fare/total missing, negative, or total > {MAX_TRIP_TOTAL:g} USD",
        ),
    ]


def flag_rules() -> list[Rule]:
    """Rules on kept rows: the trip is real, but one field should not feed the averages."""
    c = F.col
    components = sum((F.coalesce(c(x), F.lit(0.0)) for x in ("fare", "tips", "tolls", "extras")), F.lit(0.0))
    return [
        Rule("zero_distance", c("trip_miles") == 0, "0 miles recorded (meter not reporting distance)"),
        Rule(
            "speed_outlier",
            (c("trip_miles") > 0) & (_speed_mph() > MAX_SPEED_MPH),
            f"Average speed above {MAX_SPEED_MPH:g} mph",
        ),
        Rule("missing_end_timestamp", c("trip_end_timestamp").isNull(), "End timestamp missing"),
        Rule(
            "missing_pickup_area", c("pickup_community_area").isNull(), "Pickup outside Chicago or masked for privacy"
        ),
        Rule(
            "total_mismatch",
            F.abs(components - c("trip_total")) > TOTAL_TOLERANCE,
            f"fare + tips + tolls + extras differs from trip_total by more than {TOTAL_TOLERANCE:g} USD",
        ),
    ]


# Flags that make the distance unusable for distance/speed averages.
DISTANCE_FLAGS = ("zero_distance", "speed_outlier")


def _failed(rules: list[Rule]) -> Column:
    """Array of the names of the rules a row fails (NULL conditions count as passed)."""
    return F.array_compact(F.array(*[F.when(F.coalesce(r.condition, F.lit(False)), F.lit(r.name)) for r in rules]))


def flag_trips(raw: DataFrame) -> DataFrame:
    """Typed trips with `rejection_reasons` / `rejection_reason` (NULL = valid) and `quality_flags`."""
    typed = cast_raw(raw)
    # Deterministic dedup: the same duplicates are always kept, whatever the read order.
    dedup_window = Window.partitionBy("trip_id").orderBy(
        F.col("_source_file"), F.col("trip_end_timestamp"), F.xxhash64(*[F.col(c) for c in typed.columns])
    )
    return (
        typed.withColumn("_dup_rank", F.row_number().over(dedup_window))
        .withColumn("rejection_reasons", _failed(reject_rules()))
        .withColumn("rejection_reason", F.col("rejection_reasons")[0])
        .withColumn("quality_flags", _failed(flag_rules()))
        .drop("_dup_rank")
    )


def enrich(trips: DataFrame) -> DataFrame:
    """Derived columns used by the gold layer."""
    start = F.col("trip_start_timestamp")
    distance_ok = ~F.arrays_overlap(F.col("quality_flags"), F.array(*[F.lit(f) for f in DISTANCE_FLAGS]))
    return (
        trips.withColumn("trip_date", F.to_date(start))
        .withColumn("trip_hour", F.hour(start))
        .withColumn("day_of_week", F.dayofweek(start))  # 1 = Sunday ... 7 = Saturday
        .withColumn("trip_duration_min", F.round(F.col("trip_seconds") / 60.0, 2))
        .withColumn("is_distance_reliable", distance_ok)
        .withColumn("speed_mph", F.when(distance_ok, F.round(_speed_mph(), 2)))
    )


def split_valid_rejected(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    flagged = flagged.drop("_unparseable")
    valid = enrich(flagged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason", "rejection_reasons"))
    rejected = flagged.filter(F.col("rejection_reason").isNotNull()).drop("quality_flags")
    return valid, rejected


def rules_catalog() -> list[dict]:
    """Human-readable list of every rule (exposed as Dagster metadata)."""
    return [{"rule": r.name, "action": "REJECT", "description": r.description} for r in reject_rules()] + [
        {"rule": r.name, "action": "FLAG", "description": r.description} for r in flag_rules()
    ]
