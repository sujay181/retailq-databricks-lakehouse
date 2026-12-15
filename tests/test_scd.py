from conftest import ts
from pyspark.sql import functions as F

from retailq.scd import UNKNOWN_SK, add_validity, as_of, surrogate_key, with_unknown_member


def _versions(spark):
    return spark.createDataFrame(
        [
            ("P1", ts("2025-03-01 00:00:00"), ts("2025-06-01 00:00:00"), "v1"),
            ("P1", ts("2025-06-01 00:00:00"), None, "v2"),
            ("P2", ts("2025-05-01 00:00:00"), None, "only"),
        ],
        "product_id string, source_start_at timestamp, source_end_at timestamp, label string",
    )


def test_first_version_is_open_ended_backwards(spark):
    out = {r.label: r for r in add_validity(_versions(spark), "product_id").collect()}
    assert out["v1"].valid_from == ts("1900-01-01 00:00:00")
    assert out["v1"].valid_to == ts("2025-06-01 00:00:00")
    assert out["v2"].valid_from == ts("2025-06-01 00:00:00")
    assert out["v2"].valid_to == ts("9999-12-31 23:59:59")
    assert out["only"].valid_from == ts("1900-01-01 00:00:00")


def test_point_in_time_join_picks_exactly_one_version(spark):
    dim = add_validity(_versions(spark), "product_id").alias("d")
    sales = spark.createDataFrame(
        [
            ("before_ingestion", "P1", ts("2025-01-10 00:00:00")),
            ("during_v1", "P1", ts("2025-04-01 00:00:00")),
            ("on_boundary", "P1", ts("2025-06-01 00:00:00")),
            ("during_v2", "P1", ts("2025-09-01 00:00:00")),
        ],
        "sale string, product_id string, sold_at timestamp",
    ).alias("s")
    joined = sales.join(
        dim,
        (F.col("s.product_id") == F.col("d.product_id")) & as_of(F.col("s.sold_at"), "d"),
        "left",
    )
    out = {r.sale: r.label for r in joined.select("s.sale", "d.label").collect()}
    assert joined.count() == 4  # no fan-out, no loss
    assert out == {
        "before_ingestion": "v1",
        "during_v1": "v1",
        "on_boundary": "v2",  # half-open range: the new version wins on the boundary
        "during_v2": "v2",
    }


def test_surrogate_key_is_deterministic(spark):
    df = add_validity(_versions(spark), "product_id")
    a = {
        r.label: r.sk
        for r in df.select("label", surrogate_key("product_id", "valid_from").alias("sk")).collect()
    }
    b = {
        r.label: r.sk
        for r in df.select("label", surrogate_key("product_id", "valid_from").alias("sk")).collect()
    }
    assert a == b
    assert len(set(a.values())) == 3


def test_unknown_member_is_appended_once(spark):
    dim = add_validity(_versions(spark), "product_id").select(
        surrogate_key("product_id", "valid_from").alias("product_sk"),
        "product_id",
        "valid_from",
        "valid_to",
    )
    out = with_unknown_member(dim, "product_sk", {"product_id": "UNKNOWN"})
    unknown = out.where(F.col("product_sk") == UNKNOWN_SK).collect()
    assert len(unknown) == 1 and unknown[0].product_id == "UNKNOWN"
    assert out.count() == dim.count() + 1
