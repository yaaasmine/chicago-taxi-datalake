"""Download Chicago Taxi Trips from the Socrata (SODA) API, month by month, page by page.

The same code is used by the Dagster bronze asset (writing to MinIO) and as a
standalone CLI (writing to a local folder), which keeps the extraction reproducible:

    python -m taxi_pipeline.ingestion.soda --start 2023-01-01 --end 2023-04-01 --out ./data/bronze

Pages are requested with a deterministic ordering ($order=trip_start_timestamp, trip_id)
so that $offset pagination is stable, and each page is stored as-is (raw CSV).
Before downloading a month, the API is asked how many rows it holds ($select=count(*)):
the download is only accepted if it returns exactly that many rows.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from taxi_pipeline import settings

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class MonthWindow:
    start: date  # inclusive
    end: date  # exclusive

    @property
    def label(self) -> str:
        return self.start.strftime("%Y-%m")


@dataclass(frozen=True)
class Page:
    number: int
    content: bytes
    rows: int

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.content).hexdigest()


def month_windows(start: date, end: date) -> list[MonthWindow]:
    """Split [start, end) into calendar-month windows (the first/last may be partial)."""
    if start >= end:
        raise ValueError(f"start ({start}) must be before end ({end})")
    windows = []
    cursor = start
    while cursor < end:
        next_month = date(cursor.year + cursor.month // 12, cursor.month % 12 + 1, 1)
        windows.append(MonthWindow(cursor, min(next_month, end)))
        cursor = next_month
    return windows


def where_clause(window: MonthWindow) -> str:
    return (
        f"trip_start_timestamp >= '{window.start.isoformat()}T00:00:00' "
        f"AND trip_start_timestamp < '{window.end.isoformat()}T00:00:00'"
    )


def build_params(window: MonthWindow, limit: int, offset: int) -> dict[str, str]:
    return {
        "$where": where_clause(window),
        "$order": "trip_start_timestamp, trip_id",
        "$limit": str(limit),
        "$offset": str(offset),
    }


def expected_rows(source_rows: int, max_rows: int) -> int:
    """Rows a complete download must contain (the demo cap may truncate the month)."""
    return min(source_rows, max_rows) if max_rows else source_rows


MANIFEST_VERSION = 2


def manifest_is_complete(manifest: dict | None, window: MonthWindow, max_rows: int) -> bool:
    """True if a bronze manifest describes a complete download of `window` for this request.

    A month ingested with a different row cap (e.g. demo cap -> full month), or whose row count
    does not match what the API reported, is not complete and must be downloaded again.
    """
    if not manifest or manifest.get("manifest_version") != MANIFEST_VERSION:
        return False
    return (
        manifest.get("window_start") == window.start.isoformat()
        and manifest.get("window_end") == window.end.isoformat()
        and manifest.get("max_rows_per_month") == max_rows
        and manifest.get("rows") == expected_rows(manifest.get("source_rows", -1), max_rows)
    )


def count_csv_rows(content: bytes) -> int:
    """Number of data rows in a CSV payload (header excluded, quoted newlines handled)."""
    reader = csv.reader(io.StringIO(content.decode("utf-8")))
    return max(sum(1 for _ in reader) - 1, 0)


def csv_header(content: bytes) -> list[str]:
    """Column names of a CSV payload (its first line)."""
    first_line = content.split(b"\n", 1)[0].decode("utf-8").strip()
    return next(csv.reader([first_line]), [])


class SodaClient:
    def __init__(
        self,
        url: str = settings.SODA_URL,
        app_token: str | None = settings.SODA_APP_TOKEN,
        timeout: int = 600,
        session: requests.Session | None = None,
    ):
        self.url = url
        self.timeout = timeout
        self.session = session or requests.Session()
        retry = Retry(total=6, backoff_factor=5, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",))
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        if app_token:  # optional, raises the API rate limits
            self.session.headers["X-App-Token"] = app_token

    def fetch_count(self, window: MonthWindow) -> int:
        """Number of trips the API holds for `window`."""
        url = self.url.rsplit(".", 1)[0] + ".json"
        params = {"$select": "count(*) AS n", "$where": where_clause(window)}
        resp = self.session.get(url, params=params, timeout=self.timeout)
        resp.raise_for_status()
        return int(resp.json()[0]["n"])

    def fetch_page(self, window: MonthWindow, limit: int, offset: int) -> bytes:
        resp = self.session.get(self.url, params=build_params(window, limit, offset), timeout=self.timeout)
        resp.raise_for_status()
        return resp.content

    def iter_pages(self, window: MonthWindow, page_size: int, max_rows: int = 0) -> Iterator[Page]:
        """Yield pages until the API returns a short page (or max_rows is reached)."""
        offset, number = 0, 0
        while True:
            limit = page_size if not max_rows else min(page_size, max_rows - offset)
            if limit <= 0:
                return
            content = self.fetch_page(window, limit, offset)
            rows = count_csv_rows(content)
            if rows == 0:
                return
            yield Page(number, content, rows)
            if rows < limit:
                return
            offset += rows
            number += 1


def bronze_page_key(window: MonthWindow, page: Page) -> str:
    return f"{settings.BRONZE_TRIPS_PREFIX}/month={window.label}/page-{page.number:05d}.csv"


def bronze_marker_key(window: MonthWindow) -> str:
    # Spark ignores files starting with "_", so the marker never pollutes reads.
    return f"{settings.BRONZE_TRIPS_PREFIX}/month={window.label}/_SUCCESS"


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Download Chicago Taxi Trips (raw CSV) from the SODA API.")
    parser.add_argument("--start", default=settings.INGEST_START_DATE, help="inclusive, YYYY-MM-DD")
    parser.add_argument("--end", default=settings.INGEST_END_DATE, help="exclusive, YYYY-MM-DD")
    parser.add_argument("--out", default="data/bronze", help="local output folder")
    parser.add_argument("--page-size", type=int, default=settings.INGEST_PAGE_SIZE)
    parser.add_argument("--max-rows-per-month", type=int, default=settings.INGEST_MAX_ROWS_PER_MONTH)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    client = SodaClient()
    for window in month_windows(date.fromisoformat(args.start), date.fromisoformat(args.end)):
        for page in client.iter_pages(window, args.page_size, args.max_rows_per_month):
            path = Path(args.out) / bronze_page_key(window, page)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(page.content)
            log.info("%s page %d: %d rows -> %s", window.label, page.number, page.rows, path)


if __name__ == "__main__":
    _cli()
