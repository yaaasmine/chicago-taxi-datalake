"""Bronze ingestion of one month, against an in-memory S3 and a fake SODA API (no network)."""

import json
import logging
from datetime import date

import pytest
from dagster import Failure

from taxi_pipeline.assets.bronze import BronzeIngestionConfig, ingest_month
from taxi_pipeline.ingestion.soda import MonthWindow, Page
from taxi_pipeline.transformations.schema import RAW_COLUMNS

JAN = MonthWindow(date(2023, 1, 1), date(2023, 2, 1))
LOG = logging.getLogger("test")
MANIFEST = "bronze/taxi_trips/month=2023-01/_SUCCESS"


class MemoryS3:
    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, bucket, key, data, content_type="text/csv"):
        self.objects[f"{bucket}/{key}"] = data

    def read_json(self, bucket, key):
        data = self.objects.get(f"{bucket}/{key}")
        return json.loads(data) if data is not None else None

    def delete_prefix(self, bucket, prefix):
        doomed = [k for k in self.objects if k.startswith(f"{bucket}/{prefix}")]
        for k in doomed:
            del self.objects[k]
        return len(doomed)


class FakeApi:
    """Reports `count` rows but serves `served` rows, in pages of 2."""

    instances = 0

    header = (",".join(f'"{c}"' for c in RAW_COLUMNS) + "\n").encode()

    def __init__(self, count=5, served=5):
        FakeApi.instances += 1
        self.count, self.served = count, served

    def fetch_count(self, window):
        return self.count

    def iter_pages(self, window, page_size, max_rows=0):
        total = min(self.served, max_rows) if max_rows else self.served
        for number, offset in enumerate(range(0, total, 2)):
            n = min(2, total - offset)
            yield Page(number, self.header + b"".join(b"t%d\n" % i for i in range(offset, offset + n)), n)


def test_month_is_ingested_with_a_manifest():
    s3 = MemoryS3()
    result = ingest_month(JAN, BronzeIngestionConfig(), s3, LOG, client_factory=FakeApi)
    assert result["status"] == "ingested"
    manifest = json.loads(s3.objects[MANIFEST])
    assert (manifest["rows"], manifest["source_rows"], len(manifest["pages"])) == (5, 5, 3)
    assert all(f"bronze/{p['key']}" in s3.objects for p in manifest["pages"])


def test_complete_month_is_skipped_without_calling_the_api():
    s3 = MemoryS3()
    ingest_month(JAN, BronzeIngestionConfig(), s3, LOG, client_factory=FakeApi)
    before = FakeApi.instances
    assert ingest_month(JAN, BronzeIngestionConfig(), s3, LOG, client_factory=FakeApi)["status"] == "skipped"
    assert FakeApi.instances == before


def test_force_reloads_and_removes_stale_pages():
    s3 = MemoryS3()
    s3.put_bytes("bronze", "taxi_trips/month=2023-01/page-00099.csv", b"stale")
    ingest_month(JAN, BronzeIngestionConfig(force=True), s3, LOG, client_factory=FakeApi)
    assert "bronze/taxi_trips/month=2023-01/page-00099.csv" not in s3.objects


def test_truncated_download_fails_and_leaves_no_manifest():
    s3 = MemoryS3()
    with pytest.raises(Failure, match="downloaded 3 rows but the API reports 5"):
        ingest_month(JAN, BronzeIngestionConfig(), s3, LOG, client_factory=lambda: FakeApi(count=5, served=3))
    assert MANIFEST not in s3.objects


def test_demo_cap_is_part_of_the_expected_count():
    s3 = MemoryS3()
    result = ingest_month(JAN, BronzeIngestionConfig(max_rows_per_month=3), s3, LOG, client_factory=FakeApi)
    assert (result["rows"], result["source_rows"]) == (3, 5)


def test_unexpected_columns_fail_before_anything_is_written():
    class RenamedColumnApi(FakeApi):
        header = (",".join(RAW_COLUMNS).replace("trip_total", "total_amount") + "\n").encode()

    s3 = MemoryS3()
    with pytest.raises(Failure, match="unexpected columns"):
        ingest_month(JAN, BronzeIngestionConfig(), s3, LOG, client_factory=RenamedColumnApi)
    assert s3.objects == {}
