import pytest

from taxi_pipeline.launch import demo_config, run_tags


def test_run_tags_cover_a_range():
    assert run_tags("2023-01", "2023-03") == {
        "dagster/asset_partition_range_start": "2023-01",
        "dagster/asset_partition_range_end": "2023-03",
    }


@pytest.mark.parametrize("start, end", [("2022-12", "2023-01"), ("2023-03", "2023-01")])
def test_run_tags_reject_unknown_or_reversed_months(start, end):
    with pytest.raises(SystemExit):
        run_tags(start, end)


def test_demo_config_caps_bronze():
    assert demo_config()["ops"]["bronze_taxi_trips"]["config"]["max_rows_per_month"] == 100_000
