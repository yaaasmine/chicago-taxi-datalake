"""Helpers to compare layers and check table grains (used by the Dagster checks)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def count_mismatches(
    expected: dict[str, int], actual: dict[str, int], keys: set[str] | None = None
) -> dict[str, dict[str, int | None]]:
    """Keys whose counts differ, as {key: {"expected": .., "actual": ..}}.

    `keys` restricts the comparison (default: every key of either side); a key missing
    on one side counts as None.
    """
    keys = keys if keys is not None else set(expected) | set(actual)
    return {
        k: {"expected": expected.get(k), "actual": actual.get(k)}
        for k in sorted(keys)
        if expected.get(k) != actual.get(k)
    }


def within_tolerance(a: float | None, b: float | None, tolerance: float) -> bool:
    return a is not None and b is not None and abs(a - b) <= tolerance


def duplicated_keys(df: DataFrame, keys: list[str]) -> int:
    """Number of key values that appear on more than one row (0 = the grain is unique)."""
    return df.groupBy(*keys).count().filter(F.col("count") > 1).count()
