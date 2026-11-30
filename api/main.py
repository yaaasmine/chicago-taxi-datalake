"""Exposure layer: a read-only REST API over the gold Delta tables, queried in place on MinIO with DuckDB."""

from __future__ import annotations

import os
from datetime import date
from urllib.parse import urlparse

import duckdb
from fastapi import FastAPI, HTTPException, Query

GOLD_TABLES = {
    "daily_kpis": "Per-day trips, revenue, average duration / distance / speed, tip rate, flagged trips",
    "pickup_zones": "Pickup community areas ranked by trips",
    "hourly_demand": "Trips by day of week and hour",
    "payment_types": "Revenue and tips by payment type",
    "companies": "Taxi companies ranked by trips",
    "data_quality": "Kept / rejected / flagged rows per month and rule",
}

# s3://gold in Docker; a local folder in the tests.
GOLD_ROOT = os.getenv("GOLD_ROOT", "s3://gold").rstrip("/")

app = FastAPI(
    title="Chicago Taxi Trips - Gold API",
    description="Read-only access to the gold layer of the taxi lakehouse (Delta tables on MinIO, read with DuckDB).",
    version="2.0.0",
)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("LOAD delta")
    if GOLD_ROOT.startswith("s3://"):
        endpoint = urlparse(os.getenv("S3_ENDPOINT", "http://minio:9000"))
        con.execute("LOAD httpfs")
        # CREATE SECRET does not accept bound parameters, hence the escaped literals.
        con.execute(
            "CREATE SECRET minio (TYPE s3, URL_STYLE 'path', REGION 'us-east-1', "
            f"KEY_ID {_sql_literal(os.getenv('S3_ACCESS_KEY', 'minioadmin'))}, "
            f"SECRET {_sql_literal(os.getenv('S3_SECRET_KEY', 'minioadmin'))}, "
            f"ENDPOINT {_sql_literal(endpoint.netloc)}, "
            f"USE_SSL {'true' if endpoint.scheme == 'https' else 'false'})"
        )
    return con


def _query(sql: str, params: list | None = None) -> list[dict]:
    con = _connect()
    try:
        cursor = con.execute(sql, params or [])
        columns = [d[0] for d in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    except (duckdb.IOException, duckdb.InvalidInputException) as exc:  # table not materialized yet
        raise HTTPException(
            status_code=503, detail=f"Gold table not available yet, run the pipeline first ({exc})"
        ) from exc
    finally:
        con.close()


def _table(name: str) -> str:
    return f"delta_scan({_sql_literal(f'{GOLD_ROOT}/{name}')})"


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/tables", summary="List the gold tables")
def tables() -> dict:
    return GOLD_TABLES


@app.get("/tables/{name}", summary="Raw content of a gold table")
def table(name: str, limit: int = Query(100, ge=1, le=10_000)) -> list[dict]:
    if name not in GOLD_TABLES:
        raise HTTPException(status_code=404, detail=f"Unknown table '{name}'. Available: {list(GOLD_TABLES)}")
    return _query(f"SELECT * FROM {_table(name)} LIMIT ?", [limit])


@app.get("/kpis/daily", summary="Daily KPIs (revenue per day, average trip duration, ...)")
def daily_kpis(start: date | None = None, end: date | None = None) -> list[dict]:
    return _query(
        f"""
        SELECT * FROM {_table("daily_kpis")}
        WHERE (?::DATE IS NULL OR trip_date >= ?::DATE) AND (?::DATE IS NULL OR trip_date <= ?::DATE)
        ORDER BY trip_date
        """,
        [start, start, end, end],
    )


@app.get("/kpis/monthly", summary="KPIs aggregated by month")
def monthly_kpis() -> list[dict]:
    return _query(
        f"""
        SELECT strftime(trip_date, '%Y-%m') AS month,
               SUM(trips) AS trips,
               ROUND(SUM(total_revenue), 2) AS total_revenue,
               ROUND(SUM(total_revenue) / SUM(trips), 2) AS avg_trip_total,
               ROUND(SUM(avg_duration_min * trips) / SUM(trips), 2) AS avg_duration_min,
               ROUND(SUM(total_tips) / SUM(total_fare), 4) AS tip_rate
        FROM {_table("daily_kpis")}
        GROUP BY 1 ORDER BY 1
        """
    )


@app.get("/kpis/summary", summary="Headline KPIs over the whole period")
def summary() -> dict:
    rows = _query(
        f"""
        SELECT MIN(trip_date) AS first_day, MAX(trip_date) AS last_day,
               SUM(trips) AS trips, ROUND(SUM(total_revenue), 2) AS total_revenue,
               ROUND(SUM(total_revenue) / SUM(trips), 2) AS avg_trip_total,
               ROUND(SUM(avg_duration_min * trips) / SUM(trips), 2) AS avg_duration_min,
               ROUND(AVG(active_taxis), 0) AS avg_active_taxis_per_day,
               SUM(flagged_trips) AS flagged_trips
        FROM {_table("daily_kpis")}
        """
    )
    return rows[0]


@app.get("/zones/top", summary="Top pickup zones by number of trips")
def top_zones(limit: int = Query(10, ge=1, le=100)) -> list[dict]:
    return _query(f"SELECT * FROM {_table('pickup_zones')} ORDER BY rank, community_area LIMIT ?", [limit])


@app.get("/demand/hourly", summary="Demand by day of week and hour")
def hourly_demand(
    day_of_week: int | None = Query(None, ge=1, le=7, description="1 = Sunday ... 7 = Saturday"),
) -> list[dict]:
    return _query(
        f"SELECT * FROM {_table('hourly_demand')} WHERE (?::INT IS NULL OR day_of_week = ?::INT) "
        "ORDER BY day_of_week, trip_hour",
        [day_of_week, day_of_week],
    )


@app.get("/payments", summary="Revenue and tips by payment type")
def payments() -> list[dict]:
    return _query(f"SELECT * FROM {_table('payment_types')} ORDER BY trips DESC")


@app.get("/companies/top", summary="Top taxi companies by number of trips")
def top_companies(limit: int = Query(10, ge=1, le=100)) -> list[dict]:
    return _query(f"SELECT * FROM {_table('companies')} ORDER BY rank, company LIMIT ?", [limit])


@app.get("/quality", summary="Data quality report: kept / rejected / flagged rows per month and rule")
def quality(month: str | None = Query(None, pattern=r"^\d{4}-\d{2}$", description="YYYY-MM")) -> list[dict]:
    return _query(
        f"SELECT * FROM {_table('data_quality')} WHERE (?::VARCHAR IS NULL OR source_month = ?::VARCHAR) "
        "ORDER BY source_month, category, rows DESC",
        [month, month],
    )
