import datetime as dt

import pytest
from pyspark.sql import functions as F

from taxi_pipeline.transformations.cleaning import flag_trips, rules_catalog, split_valid_rejected
from tests.conftest import raw_row


def _reasons(df):
    return {r["trip_id"]: r["rejection_reason"] for r in df.select("trip_id", "rejection_reason").collect()}


def test_valid_row_is_typed_and_enriched(make_raw):
    valid, rejected = split_valid_rejected(flag_trips(make_raw([raw_row()])))
    assert rejected.count() == 0
    row = valid.first()
    assert row["trip_start_timestamp"] == dt.datetime(2023, 1, 1, 10, 0)
    assert row["trip_seconds"] == 900
    assert row["trip_miles"] == 3.5
    assert row["pickup_community_area"] == 8
    assert row["trip_date"] == dt.date(2023, 1, 1)
    assert row["trip_hour"] == 10
    assert row["day_of_week"] == 1  # 2023-01-01 is a Sunday
    assert row["trip_duration_min"] == 15.0
    assert row["speed_mph"] == 14.0
    assert row["is_distance_reliable"] is True
    assert row["quality_flags"] == []
    assert row["source_month"] == "2023-01"


def test_duplicates_are_rejected_keeping_one(make_raw):
    valid, rejected = split_valid_rejected(flag_trips(make_raw([raw_row(), raw_row()])))
    assert valid.count() == 1
    assert [r["rejection_reason"] for r in rejected.collect()] == ["duplicate_trip_id"]


def test_dedup_is_deterministic_whatever_the_row_order(make_raw):
    a = raw_row(fare="10", trip_total="13")
    b = raw_row(fare="11", trip_total="14")
    kept = []
    for rows in ([a, b], [b, a]):
        df = make_raw(rows).withColumn("_source_file", F.lit("same"))  # same file: tie on file name
        valid, _ = split_valid_rejected(flag_trips(df))
        kept.append(valid.first()["fare"])
    assert kept[0] == kept[1]


@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({"trip_id": None}, "missing_trip_id"),
        ({"trip_id": "  "}, "missing_trip_id"),
        ({"trip_start_timestamp": "not-a-date"}, "missing_start_timestamp"),
        ({"trip_end_timestamp": "2023-01-01T09:00:00.000"}, "end_before_start"),
        ({"trip_seconds": "0"}, "invalid_duration"),
        ({"trip_seconds": None}, "invalid_duration"),
        ({"trip_seconds": "99999"}, "invalid_duration"),
        ({"trip_miles": "-1"}, "invalid_distance"),
        ({"trip_miles": "500"}, "invalid_distance"),
        ({"fare": "-3"}, "invalid_amount"),
        ({"trip_total": "abc"}, "unparseable_value"),
        ({"tips": "1,50"}, "unparseable_value"),
        ({"pickup_community_area": "Loop"}, "unparseable_value"),
        ({"trip_total": "5000"}, "invalid_amount"),
    ],
)
def test_reject_rules(make_raw, overrides, reason):
    flagged = flag_trips(make_raw([raw_row(**overrides)]))
    assert list(_reasons(flagged).values()) == [reason]


def test_every_failed_rule_is_kept(make_raw):
    rejected = split_valid_rejected(flag_trips(make_raw([raw_row(trip_seconds="0", trip_miles="-1", fare="-2")])))[1]
    row = rejected.first()
    assert row["rejection_reasons"] == ["invalid_duration", "invalid_distance", "invalid_amount"]
    assert row["rejection_reason"] == "invalid_duration"


@pytest.mark.parametrize(
    "overrides, flag",
    [
        ({"trip_miles": "0"}, "zero_distance"),
        ({"trip_miles": "40", "trip_seconds": "600"}, "speed_outlier"),  # 240 mph
        ({"trip_end_timestamp": None}, "missing_end_timestamp"),
        ({"pickup_community_area": None}, "missing_pickup_area"),
        ({"trip_total": "50"}, "total_mismatch"),
    ],
)
def test_flag_rules_keep_the_row(make_raw, overrides, flag):
    valid, rejected = split_valid_rejected(flag_trips(make_raw([raw_row(**overrides)])))
    assert rejected.count() == 0
    assert valid.first()["quality_flags"] == [flag]


def test_unreliable_distance_is_excluded_from_speed(make_raw):
    valid, _ = split_valid_rejected(flag_trips(make_raw([raw_row(trip_miles="0")])))
    row = valid.first()
    assert row["is_distance_reliable"] is False and row["speed_mph"] is None


def test_unparseable_value_is_rejected_not_silently_nulled(make_raw):
    flagged = flag_trips(make_raw([raw_row(trip_total="abc"), raw_row(trip_id="t2", pickup_community_area="")]))
    reasons = {r["trip_id"]: r["rejection_reasons"] for r in flagged.collect()}
    # "abc" would become NULL: the row is rejected and the NULL total is reported too
    assert reasons["t1"] == ["unparseable_value", "invalid_amount"]
    # an empty value is a missing value, not an unparseable one
    assert reasons["t2"] == []


def test_every_row_lands_in_exactly_one_output(make_raw):
    rows = [raw_row(trip_id=f"t{i}") for i in range(5)] + [raw_row(trip_id="t0"), raw_row(trip_id="x", fare="-1")]
    valid, rejected = split_valid_rejected(flag_trips(make_raw(rows)))
    assert valid.count() + rejected.count() == len(rows)
    assert valid.count() == 5


def test_rules_catalog_lists_every_rule_once():
    names = [r["rule"] for r in rules_catalog()]
    assert len(names) == len(set(names))
    assert {r["action"] for r in rules_catalog()} == {"REJECT", "FLAG"}
