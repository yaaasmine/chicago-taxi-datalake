"""BRONZE: raw CSV pages from the SODA API, stored untouched in s3://bronze/taxi_trips/month=YYYY-MM/.

Each month folder is closed by a `_SUCCESS` manifest (row counts, SHA-256 of every page).
A month is only considered ingested when the manifest exists and its row count equals
the count reported by the API, so a truncated download can never reach silver.
"""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

from dagster import (
    AssetExecutionContext,
    BackfillPolicy,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    asset,
)

from taxi_pipeline import settings
from taxi_pipeline.ingestion.soda import (
    MANIFEST_VERSION,
    MonthWindow,
    SodaClient,
    bronze_marker_key,
    bronze_page_key,
    csv_header,
    expected_rows,
    manifest_is_complete,
)
from taxi_pipeline.partitions import MONTHLY, windows_of_run
from taxi_pipeline.resources import S3Resource
from taxi_pipeline.transformations.schema import RAW_COLUMNS


class BronzeIngestionConfig(Config):
    page_size: int = settings.INGEST_PAGE_SIZE
    max_rows_per_month: int = settings.INGEST_MAX_ROWS_PER_MONTH  # 0 = full months
    parallel_months: int = settings.INGEST_PARALLEL_MONTHS
    force: bool = False  # re-download months that are already complete


def ingest_month(
    window: MonthWindow, config: BronzeIngestionConfig, s3: S3Resource, log, client_factory=SodaClient
) -> dict:
    """Download one month into bronze (or skip it if already complete). Returns its manifest."""
    marker = bronze_marker_key(window)
    previous = None if config.force else s3.read_json(settings.BRONZE_BUCKET, marker)
    if manifest_is_complete(previous, window, config.max_rows_per_month):
        log.info(f"{window.label}: already complete ({previous['rows']} rows), skipping (force=true to reload)")
        return {**previous, "status": "skipped"}

    client = client_factory()  # one HTTP session per thread
    source_rows = client.fetch_count(window)
    target = expected_rows(source_rows, config.max_rows_per_month)
    log.info(f"{window.label}: API reports {source_rows} rows, downloading {target}")

    # Clear leftovers of a previous failed/forced run before writing.
    s3.delete_prefix(settings.BRONZE_BUCKET, f"{settings.BRONZE_TRIPS_PREFIX}/month={window.label}/")

    pages, rows = [], 0
    for page in client.iter_pages(window, config.page_size, config.max_rows_per_month):
        header = csv_header(page.content)
        if header != RAW_COLUMNS:
            # The source schema changed: stop before landing data silver would misread.
            raise Failure(
                f"{window.label}: page {page.number} has unexpected columns",
                metadata={
                    "missing": sorted(set(RAW_COLUMNS) - set(header)),
                    "unexpected": sorted(set(header) - set(RAW_COLUMNS)),
                    "header": header,
                },
            )
        key = bronze_page_key(window, page)
        s3.put_bytes(settings.BRONZE_BUCKET, key, page.content)
        rows += page.rows
        pages.append({"key": key, "rows": page.rows, "sha256": page.sha256})
        log.info(f"{window.label}: page {page.number} -> {page.rows} rows ({rows}/{target})")

    if rows != target:
        # No manifest is written: the month stays incomplete and silver refuses to read it.
        raise Failure(
            f"{window.label}: downloaded {rows} rows but the API reports {target}",
            metadata={"month": window.label, "downloaded": rows, "expected": target},
        )

    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "window_start": window.start.isoformat(),
        "window_end": window.end.isoformat(),
        "source": settings.SODA_URL,
        "source_rows": source_rows,
        "max_rows_per_month": config.max_rows_per_month,
        "rows": rows,
        "pages": pages,
        "ingested_at": datetime.now(UTC).isoformat(),
    }
    s3.put_bytes(settings.BRONZE_BUCKET, marker, json.dumps(manifest, indent=2).encode(), "application/json")
    return {**manifest, "status": "ingested"}


@asset(
    partitions_def=MONTHLY,
    # A backfill of N months runs as ONE run (months are then downloaded in parallel threads).
    backfill_policy=BackfillPolicy.single_run(),
    group_name="bronze",
    kinds={"python", "s3"},
    description="Raw Chicago taxi trips: CSV pages from the SODA API, one folder per month, unmodified, "
    "with a manifest (row counts reconciled with the API, SHA-256 per page).",
)
def bronze_taxi_trips(
    context: AssetExecutionContext, config: BronzeIngestionConfig, s3: S3Resource
) -> MaterializeResult:
    windows = windows_of_run(context)
    context.log.info(f"bronze: months {[w.label for w in windows]}, {config.parallel_months} in parallel")

    with ThreadPoolExecutor(max_workers=max(1, config.parallel_months)) as pool:
        results = list(pool.map(lambda w: ingest_month(w, config, s3, context.log), windows))

    summary = {
        w.label: {"status": r["status"], "rows": r["rows"], "source_rows": r["source_rows"], "pages": len(r["pages"])}
        for w, r in zip(windows, results, strict=True)
    }
    return MaterializeResult(
        metadata={
            "months": MetadataValue.json(summary),
            "rows": sum(r["rows"] for r in results),
            "rows_downloaded_this_run": sum(r["rows"] for r in results if r["status"] == "ingested"),
            "location": MetadataValue.path(f"s3://{settings.BRONZE_BUCKET}/{settings.BRONZE_TRIPS_PREFIX}/"),
        }
    )
