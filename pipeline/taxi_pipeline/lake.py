"""Delta Lake read/write helpers shared by the silver and gold assets."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def replace_slice(df: DataFrame, path: str, partition_by: list[str], predicate: str) -> None:
    """Atomically replace the rows matching `predicate` (e.g. one month) and leave the rest untouched.

    Delta's replaceWhere makes a partition re-run idempotent: re-processing 2023-02 rewrites
    2023-02 only, in a single commit (readers never see a half-written month). Delta also
    refuses the write if `df` holds a row outside `predicate`, which guards against a bug
    writing into the wrong month.
    """
    (df.write.format("delta").mode("overwrite").option("replaceWhere", predicate).partitionBy(*partition_by).save(path))


def overwrite(df: DataFrame, path: str) -> None:
    """Replace a whole (small) table in one commit; the previous version stays readable (time travel)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def read(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def version(spark: SparkSession, path: str) -> int:
    """Current Delta version of the table (0 = first write)."""
    return DeltaTable.forPath(spark, path).history(1).first()["version"]


def sql_in(values: list[str]) -> str:
    """SQL IN list of string literals, for replaceWhere predicates on known, internal values."""
    return "(" + ", ".join("'" + v.replace("'", "''") + "'" for v in values) + ")"
