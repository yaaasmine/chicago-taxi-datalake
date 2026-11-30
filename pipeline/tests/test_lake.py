"""Delta writes: re-processing a month replaces that month only, atomically."""

import datetime as dt

import pytest

from taxi_pipeline import lake


def _month(spark, month, n, value):
    year, mon = int(month[:4]), int(month[5:])
    return spark.createDataFrame(
        [(f"{month}-{i}", dt.date(year, mon, 1 + i), value) for i in range(n)],
        "trip_id string, trip_date date, value int",
    )


def _between(start, end):
    return f"trip_date >= '{start}' AND trip_date < '{end}'"


JAN, FEB = _between("2023-01-01", "2023-02-01"), _between("2023-02-01", "2023-03-01")


def test_replace_slice_is_idempotent_and_scoped(spark, tmp_path):
    path = str(tmp_path / "trips")
    lake.replace_slice(_month(spark, "2023-01", 3, 1), path, ["trip_date"], JAN)
    lake.replace_slice(_month(spark, "2023-02", 2, 1), path, ["trip_date"], FEB)
    # Re-run January with different data: January is replaced, February is untouched.
    lake.replace_slice(_month(spark, "2023-01", 2, 9), path, ["trip_date"], JAN)

    rows = {(r["trip_id"], r["value"]) for r in lake.read(spark, path).collect()}
    assert rows == {("2023-01-0", 9), ("2023-01-1", 9), ("2023-02-0", 1), ("2023-02-1", 1)}
    assert lake.version(spark, path) == 2
    assert lake.exists(spark, path)


def test_replace_slice_refuses_rows_outside_the_slice(spark, tmp_path):
    path = str(tmp_path / "trips")
    lake.replace_slice(_month(spark, "2023-01", 1, 1), path, ["trip_date"], JAN)
    with pytest.raises(Exception, match="(?i)replaceWhere|does not conform"):
        lake.replace_slice(_month(spark, "2023-03", 1, 1), path, ["trip_date"], JAN)


def test_overwrite_keeps_history(spark, tmp_path):
    path = str(tmp_path / "gold")
    lake.overwrite(spark.createDataFrame([(1,)], "x int"), path)
    lake.overwrite(spark.createDataFrame([(2,), (3,)], "x int"), path)
    assert lake.read(spark, path).count() == 2
    assert spark.read.format("delta").option("versionAsOf", 0).load(path).count() == 1


def test_sql_in_escapes_quotes():
    assert lake.sql_in(["2023-01", "it's"]) == "('2023-01', 'it''s')"
