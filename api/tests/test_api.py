"""API tests against small gold Delta tables written to a local folder (no MinIO needed)."""

import datetime as dt

import pyarrow as pa
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient

import main


@pytest.fixture
def client(tmp_path, monkeypatch):
    write_deltalake(
        str(tmp_path / "daily_kpis"),
        pa.table(
            {
                "trip_date": [dt.date(2023, 1, 1), dt.date(2023, 1, 2), dt.date(2023, 2, 1)],
                "trips": [10, 30, 20],
                "active_taxis": [5, 9, 7],
                "total_revenue": [100.0, 300.0, 250.0],
                "total_fare": [80.0, 240.0, 200.0],
                "total_tips": [8.0, 24.0, 30.0],
                "avg_duration_min": [10.0, 20.0, 15.0],
                "flagged_trips": [1, 2, 3],
            }
        ),
    )
    write_deltalake(
        str(tmp_path / "pickup_zones"),
        pa.table(
            {"rank": [2, 1], "community_area": [76, 8], "zone_name": ["O'Hare", "Near North Side"], "trips": [5, 9]}
        ),
    )
    write_deltalake(
        str(tmp_path / "data_quality"),
        pa.table(
            {
                "source_month": ["2023-01", "2023-01", "2023-02"],
                "category": ["KEPT", "REJECT", "KEPT"],
                "rule": ["valid", "invalid_amount", "valid"],
                "rows": [98, 2, 50],
            }
        ),
    )
    monkeypatch.setattr(main, "GOLD_ROOT", str(tmp_path).replace("\\", "/"))
    return TestClient(main.app)


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_summary_weights_averages_by_trips(client):
    body = client.get("/kpis/summary").json()
    assert body["trips"] == 60
    assert body["total_revenue"] == 650.0
    assert body["avg_duration_min"] == round((10 * 10 + 30 * 20 + 20 * 15) / 60, 2)
    assert body["flagged_trips"] == 6


def test_daily_kpis_date_filter(client):
    rows = client.get("/kpis/daily", params={"start": "2023-01-02", "end": "2023-01-31"}).json()
    assert [r["trip_date"] for r in rows] == ["2023-01-02"]


def test_monthly_kpis(client):
    rows = client.get("/kpis/monthly").json()
    assert [(r["month"], r["trips"]) for r in rows] == [("2023-01", 40), ("2023-02", 20)]
    assert rows[0]["tip_rate"] == 0.1


def test_top_zones_ordered_by_rank(client):
    rows = client.get("/zones/top", params={"limit": 1}).json()
    assert [r["zone_name"] for r in rows] == ["Near North Side"]


def test_quality_filter_by_month(client):
    rows = client.get("/quality", params={"month": "2023-01"}).json()
    assert {(r["category"], r["rows"]) for r in rows} == {("KEPT", 98), ("REJECT", 2)}
    assert client.get("/quality", params={"month": "jan"}).status_code == 422


def test_unknown_table_is_404(client):
    assert client.get("/tables/nope").status_code == 404


def test_missing_table_is_503(client):
    assert client.get("/payments").status_code == 503
