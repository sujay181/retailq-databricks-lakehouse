"""Table-level data-quality checks that row expectations cannot express.

Each check returns one row: (check_name, severity, failed_count, passed, details).
The dq_checks dataset unions them; a failed *critical* check stops the pipeline,
a failed *warning* check is recorded and the run carries on.
"""

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CRITICAL = "critical"
WARNING = "warning"


def _result(failed: DataFrame, name: str, severity: str, details: str) -> DataFrame:
    """`failed` is a one-row DataFrame with a single column `failed_count`."""
    return failed.select(
        F.lit(name).alias("check_name"),
        F.lit(severity).alias("severity"),
        F.col("failed_count").cast("bigint").alias("failed_count"),
        (F.col("failed_count") == 0).alias("passed"),
        F.lit(details).alias("details"),
    )


def check_unique(df: DataFrame, key: str, name: str, severity: str = CRITICAL) -> DataFrame:
    """Number of key values that appear more than once (NULL keys count as failures)."""
    dupes = df.groupBy(key).count().where(F.col("count") > 1).agg(F.count("*").alias("n"))
    nulls = df.where(F.col(key).isNull()).agg(F.count("*").alias("m"))
    failed = dupes.crossJoin(nulls).select((F.col("n") + F.col("m")).alias("failed_count"))
    return _result(failed, name, severity, f"{key} must be unique and not null")


def check_unknown_members(
    fact: DataFrame, sk_col: str, name: str, severity: str = WARNING
) -> DataFrame:
    failed = fact.where(F.col(sk_col) == -1).agg(F.count("*").alias("failed_count"))
    return _result(failed, name, severity, f"rows whose {sk_col} resolved to the unknown member")


def check_all_accounted_for(
    bronze: DataFrame, silver: DataFrame, quarantined: DataFrame, key: str, name: str
) -> DataFrame:
    """Reconciliation: every Bronze key is either in Silver or in quarantine.

    This is what proves "no silent data loss" between layers.
    """
    landed = bronze.select(F.trim(F.col(key)).alias("k")).where("k IS NOT NULL AND k <> ''")
    landed = landed.distinct()
    in_silver = silver.select(F.col(key).alias("k"))
    in_quarantine = quarantined.select(F.col("record_key").alias("k"))
    missing = landed.join(in_silver, "k", "left_anti").join(in_quarantine, "k", "left_anti")
    failed = missing.agg(F.count("*").alias("failed_count"))
    return _result(
        failed, name, CRITICAL, f"{key} values in Bronze missing from Silver and quarantine"
    )


def check_ambiguous_names(ambiguous: DataFrame, name: str) -> DataFrame:
    failed = ambiguous.agg(F.count("*").alias("failed_count"))
    return _result(
        failed, name, WARNING, "opportunity names shared by more than one live opportunity"
    )


def check_freshness(df: DataFrame, ts_col: str, max_age_days: int, name: str) -> DataFrame:
    """Fails (as a warning) when the newest record is older than max_age_days."""
    newest = df.agg(F.max(ts_col).alias("newest"))
    failed = newest.select(
        F.when(
            F.col("newest").isNull()
            | (F.datediff(F.current_date(), F.to_date("newest")) > max_age_days),
            1,
        )
        .otherwise(0)
        .alias("failed_count")
    )
    return _result(failed, name, WARNING, f"newest {ts_col} older than {max_age_days} days")


def combine(results: list[DataFrame]) -> DataFrame:
    return reduce(DataFrame.unionByName, results).withColumn("checked_at", F.current_timestamp())
