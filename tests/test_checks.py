from retailq import checks


def _result(df):
    rows = df.collect()
    assert len(rows) == 1
    return rows[0]


def test_check_unique_counts_duplicates_and_nulls(spark):
    df = spark.createDataFrame([("a",), ("a",), ("b",), (None,)], "k string")
    r = _result(checks.check_unique(df, "k", "grain"))
    assert r.failed_count == 2 and r.passed is False and r.severity == "critical"


def test_check_unique_passes(spark):
    df = spark.createDataFrame([("a",), ("b",)], "k string")
    assert _result(checks.check_unique(df, "k", "grain")).passed is True


def test_reconciliation_finds_rows_lost_between_layers(spark):
    bronze = spark.createDataFrame(
        [("T1",), ("T2",), ("T3",), (" T4 ",), (None,)], "transaction_id string"
    )
    silver = spark.createDataFrame([("T1",)], "transaction_id string")
    quarantined = spark.createDataFrame([("T2",), ("T4",)], "record_key string")
    r = _result(
        checks.check_all_accounted_for(bronze, silver, quarantined, "transaction_id", "recon")
    )
    assert r.failed_count == 1  # T3 vanished


def test_freshness(spark):
    from conftest import ts

    old = spark.createDataFrame([(ts("2020-01-01 00:00:00"),)], "t timestamp")
    assert _result(checks.check_freshness(old, "t", 30, "fresh")).passed is False


def test_combine_adds_timestamp(spark):
    df = spark.createDataFrame([("a",)], "k string")
    out = checks.combine(
        [
            checks.check_unique(df, "k", "x"),
            checks.check_unknown_members(
                spark.createDataFrame([(-1,), (5,)], "sk bigint"), "sk", "y"
            ),
        ]
    )
    assert out.count() == 2 and "checked_at" in out.columns
    assert {r.check_name: r.failed_count for r in out.collect()} == {"x": 0, "y": 1}
