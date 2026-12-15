"""Column-level cleaning helpers shared by the Silver datasets."""

from pyspark.sql import Column
from pyspark.sql import functions as F

MONEY = "decimal(12,2)"
AMOUNT = "decimal(14,2)"  # quantity * price needs more headroom than a unit price

# Format used by the point-of-sale CSV exports, e.g. "15-Jan-2025 02.30.00 PM".
TRANSACTION_TS_FORMAT = "dd-MMM-yyyy hh.mm.ss a"


def clean_string(col: Column | str) -> Column:
    """Trim whitespace and turn empty strings into NULL."""
    c = F.col(col) if isinstance(col, str) else col
    trimmed = F.trim(c)
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def title_case(col: Column | str) -> Column:
    """clean_string plus consistent title casing for descriptive text."""
    return F.initcap(clean_string(col))


def normalize_key(col: Column | str) -> Column:
    """Normalise a free-text business key (trim, collapse spaces, upper case) for joining."""
    return F.upper(F.regexp_replace(clean_string(col), r"\s+", " "))


def safe_cast(col_name: str, data_type: str) -> Column:
    """Cast that returns NULL instead of failing the pipeline on a malformed value.

    ANSI mode is on by default on serverless, so a plain CAST of "abc" to INT raises an
    error and stops the update. try_cast keeps the row; the NULL then fails a quality
    rule and the row lands in the quarantine table with the reason.
    """
    return F.expr(f"try_cast(trim(`{col_name}`) AS {data_type})")


def safe_to_timestamp(col_name: str, fmt: str) -> Column:
    return F.expr(f"try_to_timestamp(trim(`{col_name}`), '{fmt}')")
