from taxi_pipeline.transformations.reconcile import count_mismatches, duplicated_keys, within_tolerance


def test_count_mismatches_reports_differences_and_missing_keys():
    assert count_mismatches({"a": 1, "b": 2}, {"a": 1, "b": 2}) == {}
    assert count_mismatches({"a": 1, "b": 2}, {"a": 1, "b": 3, "c": 4}) == {
        "b": {"expected": 2, "actual": 3},
        "c": {"expected": None, "actual": 4},
    }


def test_count_mismatches_can_be_restricted_to_some_keys():
    # bronze holds a month silver has not processed yet: not a mismatch for silver's months
    assert count_mismatches({"2023-01": 5, "2023-02": 7}, {"2023-01": 5}, keys={"2023-01"}) == {}


def test_within_tolerance():
    assert within_tolerance(10.0, 10.004, 0.005)
    assert not within_tolerance(10.0, 10.01, 0.005)
    assert not within_tolerance(None, 1.0, 1.0)


def test_duplicated_keys(spark):
    df = spark.createDataFrame([("a", 1), ("a", 2), ("b", 1), ("c", 1), ("c", 1)], ["k1", "k2"])
    assert duplicated_keys(df, ["k1"]) == 2  # "a" and "c"
    assert duplicated_keys(df, ["k1", "k2"]) == 1  # ("c", 1)
