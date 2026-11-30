"""The Dagster code location loads, and the job / checks are wired as documented."""

from dagster import AssetKey, Definitions

from taxi_pipeline.definitions import defs

ALL_ASSETS = [
    "bronze_taxi_trips",
    "silver_taxi_trips",
    "gold_daily_kpis",
    "gold_pickup_zones",
    "gold_hourly_demand",
    "gold_payment_types",
    "gold_companies",
    "gold_data_quality",
]


def test_definitions_load():
    Definitions.validate_loadable(defs)


def test_job_is_monthly_partitioned_and_covers_every_asset():
    job = defs.resolve_job_def("taxi_trips_pipeline")
    assert job.partitions_def.get_partition_keys() == ["2023-01", "2023-02", "2023-03"]
    keys = {k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert set(ALL_ASSETS) <= keys


def test_every_asset_is_checked():
    check_keys = defs.resolve_asset_graph().asset_check_keys
    checked = {key.asset_key for key in check_keys}
    for asset in ALL_ASSETS:
        assert AssetKey(asset) in checked, asset
    assert len(check_keys) == 18
