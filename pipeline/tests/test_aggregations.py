import datetime as dt

import pytest

from taxi_pipeline.transformations import aggregations
from taxi_pipeline.transformations.cleaning import flag_trips, split_valid_rejected
from taxi_pipeline.transformations.reference import UNKNOWN_ZONE, community_areas_df
from tests.conftest import raw_row


@pytest.fixture
def trips(make_raw):
    rows = [
        # Sunday 2023-01-01: 2 trips from the Loop (32), 1 from O'Hare (76)
        raw_row(trip_id="a", pickup_community_area="32", fare="10", tips="2", trip_total="12", trip_seconds="600"),
        raw_row(trip_id="b", pickup_community_area="32", fare="20", tips="0", trip_total="20", trip_seconds="1200"),
        raw_row(
            trip_id="c",
            pickup_community_area="76",
            fare="40",
            tips="8",
            trip_total="50",
            trip_seconds="1800",
            taxi_id="taxi-b",
            payment_type="Cash",
        ),
        # Monday 2023-01-02: 1 trip from outside Chicago
        raw_row(
            trip_id="d",
            pickup_community_area=None,
            fare="30",
            tips="0",
            trip_total="30",
            trip_start_timestamp="2023-01-02T23:10:00.000",
            trip_end_timestamp="2023-01-02T23:40:00.000",
        ),
    ]
    valid, _ = split_valid_rejected(flag_trips(make_raw(rows)))
    return valid


def test_daily_kpis(trips):
    rows = {r["trip_date"]: r for r in aggregations.daily_kpis(trips).collect()}
    day1 = rows[dt.date(2023, 1, 1)]
    assert day1["trips"] == 3
    assert day1["active_taxis"] == 2
    assert day1["total_revenue"] == 82.0
    assert day1["avg_duration_min"] == 20.0
    assert day1["tip_rate"] == round(10 / 70, 4)
    assert rows[dt.date(2023, 1, 2)]["trips"] == 1


def test_pickup_zones_ranking_and_names(spark, trips):
    rows = aggregations.pickup_zones(trips, community_areas_df(spark)).collect()
    assert rows[0]["zone_name"] == "Loop" and rows[0]["rank"] == 1 and rows[0]["trips"] == 2
    assert {r["zone_name"] for r in rows} == {"Loop", "O'Hare", UNKNOWN_ZONE}
    assert sum(r["share_of_trips"] for r in rows) == pytest.approx(1.0)


def test_hourly_demand(trips):
    rows = aggregations.hourly_demand(trips).collect()
    monday = [r for r in rows if r["day_name"] == "Monday"]
    assert len(monday) == 1 and monday[0]["trip_hour"] == 23
    assert sum(r["trips"] for r in rows) == 4


def test_payment_types(trips):
    rows = {r["payment_type"]: r for r in aggregations.payment_types(trips).collect()}
    assert rows["Credit Card"]["trips"] == 3
    assert rows["Cash"]["total_revenue"] == 50.0


def test_avg_miles_ignores_unreliable_distances(make_raw):
    rows = [
        raw_row(trip_id="ok", trip_miles="4"),
        raw_row(trip_id="zero", trip_miles="0"),
        raw_row(trip_id="fast", trip_miles="60", trip_seconds="900"),
    ]  # 240 mph
    valid, _ = split_valid_rejected(flag_trips(make_raw(rows)))
    day = aggregations.daily_kpis(valid).first()
    assert day["trips"] == 3
    assert day["avg_miles"] == 4.0  # zero / fast trips left out of the average
    assert day["avg_speed_mph"] == 16.0  # 4 miles in 15 min
    assert day["flagged_trips"] == 2


def test_companies_ranking(trips):
    rows = aggregations.companies(trips).collect()
    assert [(r["rank"], r["company"], r["trips"]) for r in rows] == [(1, "Flash Cab", 4)]
    assert rows[0]["taxis"] == 2 and rows[0]["trips_per_taxi"] == 2.0


def test_data_quality_report_adds_up_to_bronze(make_raw):
    rows = [
        raw_row(trip_id="a"),
        raw_row(trip_id="a"),
        raw_row(trip_id="b", trip_miles="0"),
        raw_row(trip_id="c", fare="-1"),
    ]
    valid, rejected = split_valid_rejected(flag_trips(make_raw(rows)))
    report = {(r["category"], r["rule"]): r for r in aggregations.data_quality(valid, rejected).collect()}
    assert report[("KEPT", "valid")]["rows"] == 2
    assert report[("REJECT", "duplicate_trip_id")]["rows"] == 1
    assert report[("REJECT", "invalid_amount")]["rows"] == 1
    assert report[("FLAG", "zero_distance")]["rows"] == 1
    assert sum(r["rows"] for (cat, _), r in report.items() if cat != "FLAG") == len(rows)
    assert report[("KEPT", "valid")]["share_of_month"] == 0.5
