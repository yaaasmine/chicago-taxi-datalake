"""Monthly partitions shared by the bronze and silver assets."""

from __future__ import annotations

from datetime import date

from dagster import AssetExecutionContext, MonthlyPartitionsDefinition

from taxi_pipeline import settings
from taxi_pipeline.ingestion.soda import MonthWindow, month_windows

# One partition per calendar month of [INGEST_START_DATE, INGEST_END_DATE), keyed "YYYY-MM".
MONTHLY = MonthlyPartitionsDefinition(
    start_date=settings.INGEST_START_DATE[:7],
    end_date=settings.INGEST_END_DATE[:7],
    fmt="%Y-%m",
)


def windows_of_run(context: AssetExecutionContext) -> list[MonthWindow]:
    """Month windows covered by the run (one month, or a range for a single-run backfill)."""
    tw = context.partition_time_window
    return month_windows(date(tw.start.year, tw.start.month, 1), date(tw.end.year, tw.end.month, 1))
