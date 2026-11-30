from datetime import date

import pytest

from taxi_pipeline.ingestion.soda import (
    MANIFEST_VERSION,
    MonthWindow,
    SodaClient,
    build_params,
    count_csv_rows,
    csv_header,
    expected_rows,
    manifest_is_complete,
    month_windows,
)


def test_month_windows_split_on_calendar_months():
    windows = month_windows(date(2023, 1, 15), date(2023, 4, 1))
    assert [(w.start, w.end) for w in windows] == [
        (date(2023, 1, 15), date(2023, 2, 1)),
        (date(2023, 2, 1), date(2023, 3, 1)),
        (date(2023, 3, 1), date(2023, 4, 1)),
    ]
    assert windows[0].label == "2023-01"


def test_month_windows_crosses_year():
    windows = month_windows(date(2022, 12, 1), date(2023, 2, 1))
    assert [w.label for w in windows] == ["2022-12", "2023-01"]


def test_month_windows_rejects_empty_range():
    with pytest.raises(ValueError):
        month_windows(date(2023, 1, 1), date(2023, 1, 1))


def test_build_params_is_deterministic_and_bounded():
    params = build_params(MonthWindow(date(2023, 1, 1), date(2023, 2, 1)), limit=10, offset=20)
    assert params["$where"] == (
        "trip_start_timestamp >= '2023-01-01T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'"
    )
    assert params["$order"] == "trip_start_timestamp, trip_id"
    assert (params["$limit"], params["$offset"]) == ("10", "20")


def test_csv_header_reads_quoted_column_names():
    assert csv_header(b'"trip_id","fare"\n"t1","12.5"\n') == ["trip_id", "fare"]
    assert csv_header(b"trip_id,fare\r\n") == ["trip_id", "fare"]


def test_count_csv_rows_handles_quoted_newlines():
    assert count_csv_rows(b'"a","b"\n"1","x"\n"2","multi\nline"\n') == 2
    assert count_csv_rows(b'"a","b"\n') == 0


class FakeClient(SodaClient):
    """Serves `total` rows in pages, recording every requested (limit, offset)."""

    def __init__(self, total):
        super().__init__(app_token=None)
        self.total, self.calls = total, []

    def fetch_page(self, window, limit, offset):
        self.calls.append((limit, offset))
        n = max(0, min(limit, self.total - offset))
        return b'"trip_id"\n' + b"".join(b'"t%d"\n' % i for i in range(offset, offset + n))


def test_pagination_stops_on_short_page():
    client = FakeClient(total=25)
    pages = list(client.iter_pages(MonthWindow(date(2023, 1, 1), date(2023, 2, 1)), page_size=10))
    assert [p.rows for p in pages] == [10, 10, 5]
    assert client.calls == [(10, 0), (10, 10), (10, 20)]


def test_pagination_exact_multiple_ends_with_empty_page():
    client = FakeClient(total=20)
    pages = list(client.iter_pages(MonthWindow(date(2023, 1, 1), date(2023, 2, 1)), page_size=10))
    assert [p.rows for p in pages] == [10, 10]


def test_pagination_respects_max_rows():
    client = FakeClient(total=100)
    pages = list(client.iter_pages(MonthWindow(date(2023, 1, 1), date(2023, 2, 1)), page_size=10, max_rows=25))
    assert [p.rows for p in pages] == [10, 10, 5]
    assert client.calls[-1] == (5, 20)


# --- API count / manifest -------------------------------------------------------------------

JAN = MonthWindow(date(2023, 1, 1), date(2023, 2, 1))


def _manifest(**overrides):
    m = {
        "manifest_version": MANIFEST_VERSION,
        "window_start": "2023-01-01",
        "window_end": "2023-02-01",
        "max_rows_per_month": 0,
        "source_rows": 100,
        "rows": 100,
    }
    m.update(overrides)
    return m


@pytest.mark.parametrize(
    "manifest, max_rows, complete",
    [
        (_manifest(), 0, True),
        (None, 0, False),
        (_manifest(manifest_version=1), 0, False),  # old format: re-ingest
        (_manifest(rows=99), 0, False),  # truncated download
        (_manifest(max_rows_per_month=10, rows=10), 0, False),  # demo cap -> full month requested
        (_manifest(max_rows_per_month=10, rows=10), 10, True),
        (_manifest(window_end="2023-01-15"), 0, False),
    ],
)
def test_manifest_is_complete(manifest, max_rows, complete):
    assert manifest_is_complete(manifest, JAN, max_rows) is complete


def test_expected_rows_respects_cap():
    assert expected_rows(100, 0) == 100
    assert expected_rows(100, 10) == 10
    assert expected_rows(5, 10) == 5


class _Resp:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


class _Session:
    def __init__(self):
        self.headers, self.calls = {}, []

    def mount(self, *_):
        pass

    def get(self, url, params, timeout):
        self.calls.append((url, params))
        return _Resp([{"n": "414478"}])


def test_fetch_count_queries_the_json_endpoint_with_the_same_filter():
    session = _Session()
    assert SodaClient(session=session).fetch_count(JAN) == 414478
    url, params = session.calls[0]
    assert url.endswith("/wrvz-psew.json")
    assert params["$select"] == "count(*) AS n"
    assert params["$where"] == build_params(JAN, 1, 0)["$where"]


def test_page_sha256_is_content_hash():
    import hashlib

    from taxi_pipeline.ingestion.soda import Page

    assert Page(0, b"abc", 1).sha256 == hashlib.sha256(b"abc").hexdigest()
