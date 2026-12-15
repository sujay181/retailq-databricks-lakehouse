from pyspark.sql import functions as F

from retailq.cleaning import clean_string, normalize_key, safe_cast, title_case


def test_clean_string_trims_and_nulls_blanks(spark):
    df = spark.createDataFrame([("  a b ",), ("   ",), ("",), (None,)], "v string")
    assert [r.v for r in df.select(clean_string("v").alias("v")).collect()] == [
        "a b",
        None,
        None,
        None,
    ]


def test_title_case(spark):
    df = spark.createDataFrame([("  sAMSUNG electronics ",)], "v string")
    assert df.select(title_case("v").alias("v")).first().v == "Samsung Electronics"


def test_normalize_key_ignores_case_and_spacing(spark):
    df = spark.createDataFrame([(" acme   q1 deal ",), ("ACME Q1 DEAL",)], "v string")
    keys = {r.k for r in df.select(normalize_key("v").alias("k")).collect()}
    assert keys == {"ACME Q1 DEAL"}


def test_safe_cast_returns_null_instead_of_failing_under_ansi(spark):
    df = spark.createDataFrame([("12",), ("abc",), (" 7 ",)], "v string")
    out = [r.n for r in df.select(safe_cast("v", "INT").alias("n")).collect()]
    assert out == [12, None, 7]


def test_plain_cast_would_fail_under_ansi(spark):
    """Documents why safe_cast exists: ANSI mode raises on a bad cast."""
    import pytest
    from pyspark.errors import NumberFormatException

    df = spark.createDataFrame([("abc",)], "v string")
    with pytest.raises(NumberFormatException):
        df.select(F.col("v").cast("int")).collect()
