"""Helpers for SCD Type 2 dimensions and point-in-time joins."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Open-ended validity boundaries. Using real timestamps instead of NULLs keeps the
# point-in-time join a simple half-open range check: valid_from <= ts < valid_to.
VALID_FROM_MIN = "1900-01-01 00:00:00"
VALID_TO_MAX = "9999-12-31 23:59:59"

UNKNOWN_SK = -1


def add_validity(df: DataFrame, key: str) -> DataFrame:
    """Turn source version boundaries into non-null valid_from / valid_to columns.

    The earliest known version of each key is treated as valid from VALID_FROM_MIN.
    Without this, a sale recorded before the dimension row was first ingested (very
    common when history starts on the day ingestion was switched on) would find no
    matching version and lose its product or customer.
    """
    first_version = Window.partitionBy(key).orderBy(F.col("source_start_at").asc_nulls_first())
    is_first = F.row_number().over(first_version) == 1
    return df.withColumn(
        "valid_from",
        F.when(is_first, F.lit(VALID_FROM_MIN).cast("timestamp")).otherwise(
            F.col("source_start_at")
        ),
    ).withColumn(
        "valid_to", F.coalesce(F.col("source_end_at"), F.lit(VALID_TO_MAX).cast("timestamp"))
    )


def surrogate_key(*cols: str) -> Column:
    """Deterministic surrogate key (hash of natural key + version start).

    Materialized views can be fully recomputed, which would renumber an identity
    column and break every fact that points at it. A hash of the business key and
    valid_from stays the same across recomputes.
    """
    return F.xxhash64(*[F.col(c) for c in cols])


def with_unknown_member(dim: DataFrame, sk_col: str, label_cols: dict[str, str]) -> DataFrame:
    """Append the conventional 'unknown' row (sk = -1) that unmatched facts point to."""
    unknown = dim.sparkSession.range(1).select(
        F.lit(UNKNOWN_SK).cast("bigint").alias(sk_col),
        *[F.lit(v).alias(k) for k, v in label_cols.items()],
        F.lit(VALID_FROM_MIN).cast("timestamp").alias("valid_from"),
        F.lit(VALID_TO_MAX).cast("timestamp").alias("valid_to"),
        F.lit(True).alias("is_current"),
    )
    return dim.unionByName(unknown, allowMissingColumns=True)


def as_of(ts: Column, dim_alias: str) -> Column:
    """Join condition: the dimension version that was valid at timestamp `ts`."""
    return (ts >= F.col(f"{dim_alias}.valid_from")) & (ts < F.col(f"{dim_alias}.valid_to"))
