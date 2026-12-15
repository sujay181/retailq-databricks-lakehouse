import re

import pytest
from conftest import BRONZE_TRANSACTIONS, make_df, tx_row
from pyspark.sql import functions as F

from retailq.quality import (
    RULES,
    hard_expectations,
    passes_hard_rules,
    quarantine,
    warn_expectations,
)
from retailq.silver import prepare_transactions


@pytest.fixture
def prepared(spark):
    rows = [
        tx_row(transaction_id="OK"),
        tx_row(transaction_id="NEG_QTY", quantity="-1"),
        tx_row(transaction_id="BAD_TS", transaction_timestamp="not a date"),
        tx_row(transaction_id="BIG_DISCOUNT", discount_amount="5000"),
        tx_row(transaction_id=None),
        tx_row(transaction_id="WARN_ONLY", payment_mode="Cheque"),
    ]
    return prepare_transactions(make_df(spark, BRONZE_TRANSACTIONS, rows))


def test_silver_and_quarantine_are_exact_complements(prepared):
    rules = RULES["transactions"]
    kept = prepared.where(passes_hard_rules(rules))
    rejected = quarantine(prepared, "transactions", rules)
    assert kept.count() + rejected.count() == prepared.count()
    assert {r.transaction_id for r in kept.collect()} == {"OK", "WARN_ONLY"}


def test_quarantine_records_reasons(prepared):
    rejected = {
        r.record_key: r
        for r in quarantine(prepared, "transactions", RULES["transactions"]).collect()
    }
    # A negative quantity also makes gross negative, so the discount check fires too.
    assert rejected["NEG_QTY"].failed_rules == ["quantity_positive", "discount_within_gross"]
    assert rejected["BAD_TS"].failed_rules == ["timestamp_parsed"]
    assert rejected["BIG_DISCOUNT"].failed_rules == ["discount_within_gross"]
    assert "transaction_id_present" in rejected[None].failed_rules
    assert rejected["NEG_QTY"].dataset == "transactions"
    assert '"transaction_id":"NEG_QTY"' in rejected["NEG_QTY"].record


def test_warning_rules_do_not_quarantine(prepared):
    rejected_keys = {
        r.record_key for r in quarantine(prepared, "transactions", RULES["transactions"]).collect()
    }
    assert "WARN_ONLY" not in rejected_keys
    warn = warn_expectations(RULES["transactions"])["payment_mode_known"]
    row = prepared.where("transaction_id = 'WARN_ONLY'").select(F.expr(warn).alias("ok")).first()
    assert row.ok is False


SQL_WORDS = {"is", "not", "null", "and", "or", "in", "between"}


@pytest.mark.parametrize("dataset", sorted(RULES))
def test_every_rule_is_null_safe(spark, dataset):
    """On an all-NULL row every rule must give true or false, never NULL, or the
    expectation and the quarantine split could disagree about that row."""
    rules = RULES[dataset]
    exprs = {**hard_expectations(rules), **warn_expectations(rules)}
    raw = " ".join([*rules.hard.values(), *rules.warn.values()])
    raw = re.sub(r"'[^']*'", "", raw)  # drop string literals
    cols = sorted(set(re.findall(r"[a-z_]+", raw)) - SQL_WORDS)
    all_null = spark.createDataFrame(
        [tuple(None for _ in cols)], ", ".join(f"{c} string" for c in cols)
    )
    for name, expr in exprs.items():
        value = all_null.select(F.expr(expr).alias("v")).first().v
        assert value is not None, f"{dataset}.{name} evaluated to NULL"


def test_rule_names_are_unique_per_dataset():
    for rules in RULES.values():
        assert not set(rules.hard) & set(rules.warn)
