"""Data-quality rules for the Silver layer, in one place.

Two severities:

* ``hard`` rules mean the row is wrong or unusable (no key, negative price, a value
  that could not be parsed). The row is dropped from Silver and written to the
  quarantine table with the names of the rules it broke.
* ``warn`` rules mean the row is usable but incomplete (unknown payment mode, missing
  supplier). The row stays in Silver and the failure is counted in the pipeline
  event log.

Rules are SQL boolean expressions so the same text drives the pipeline expectations,
the quarantine split and the unit tests.
"""

from dataclasses import dataclass, field
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Salesforce standard opportunity stages.
OPPORTUNITY_STAGES = (
    "Prospecting",
    "Qualification",
    "Needs Analysis",
    "Value Proposition",
    "Id. Decision Makers",
    "Perception Analysis",
    "Proposal/Price Quote",
    "Negotiation/Review",
    "Closed Won",
    "Closed Lost",
)
PAYMENT_MODES = ("UPI", "Card", "Cash", "Net Banking")


def _in_list(col: str, values: tuple[str, ...]) -> str:
    quoted = ", ".join("'" + v.replace("'", "''") + "'" for v in values)
    return f"{col} IN ({quoted})"


@dataclass(frozen=True)
class RuleSet:
    key: str  # column that identifies a record, used in the quarantine table
    hard: dict[str, str]
    warn: dict[str, str] = field(default_factory=dict)


RULES: dict[str, RuleSet] = {
    "transactions": RuleSet(
        key="transaction_id",
        hard={
            "transaction_id_present": "transaction_id IS NOT NULL",
            "timestamp_parsed": "transaction_timestamp IS NOT NULL",
            "quantity_positive": "quantity IS NOT NULL AND quantity > 0",
            "selling_price_valid": "selling_price IS NOT NULL AND selling_price >= 0",
            "discount_valid": "discount_amount IS NOT NULL AND discount_amount >= 0",
            "discount_within_gross": "gross_amount IS NOT NULL AND discount_amount <= gross_amount",
        },
        warn={
            "product_id_present": "product_id IS NOT NULL",
            "opportunity_name_present": "opportunity_name IS NOT NULL",
            "payment_mode_known": _in_list("payment_mode", PAYMENT_MODES),
            "sales_channel_present": "sales_channel IS NOT NULL",
        },
    ),
    "opportunity": RuleSet(
        key="id",
        hard={
            "id_present": "id IS NOT NULL",
            "amount_not_negative": "amount IS NULL OR amount >= 0",
            "probability_in_range": "probability IS NULL OR probability BETWEEN 0 AND 100",
        },
        warn={
            "name_present": "name IS NOT NULL",
            "stage_known": _in_list("stage_name", OPPORTUNITY_STAGES),
        },
    ),
    "account": RuleSet(
        key="id",
        hard={"id_present": "id IS NOT NULL"},
        warn={"customer_name_present": "customer_name IS NOT NULL"},
    ),
    "product_catalog": RuleSet(
        key="product_id",
        hard={
            "product_id_present": "product_id IS NOT NULL",
            "unit_price_valid": "unit_price IS NOT NULL AND unit_price >= 0",
            "product_name_present": "product_name IS NOT NULL",
            "category_present": "category IS NOT NULL",
            "brand_present": "brand IS NOT NULL",
        },
        warn={"supplier_name_present": "supplier_name IS NOT NULL"},
    ),
    "inventory": RuleSet(
        key="inventory_id",
        hard={
            "inventory_id_present": "inventory_id IS NOT NULL",
            # Zero is a real state (out of stock); only negative stock is an error.
            "stock_not_negative": "stock_quantity IS NOT NULL AND stock_quantity >= 0",
        },
        warn={
            "product_id_present": "product_id IS NOT NULL",
            "store_id_present": "store_id IS NOT NULL",
            "reorder_level_not_negative": "reorder_level IS NULL OR reorder_level >= 0",
        },
    ),
}


def _null_safe(expr: str) -> str:
    """A rule that evaluates to NULL counts as failed, in expectations and quarantine alike."""
    return f"coalesce(({expr}), false)"


def hard_expectations(rules: RuleSet) -> dict[str, str]:
    return {name: _null_safe(expr) for name, expr in rules.hard.items()}


def warn_expectations(rules: RuleSet) -> dict[str, str]:
    return {name: _null_safe(expr) for name, expr in rules.warn.items()}


def passes_hard_rules(rules: RuleSet) -> Column:
    return reduce(lambda a, b: a & b, [F.expr(e) for e in hard_expectations(rules).values()])


def failed_rule_names(rules: RuleSet) -> Column:
    """array<string> of the hard rules a row breaks (empty when it passes)."""
    flags = [F.when(~F.expr(expr), F.lit(name)) for name, expr in hard_expectations(rules).items()]
    return F.array_compact(F.array(*flags))


def quarantine(prepared: DataFrame, dataset: str, rules: RuleSet) -> DataFrame:
    """Rows that break at least one hard rule, in a schema shared by every dataset."""
    return (
        prepared.where(~passes_hard_rules(rules))
        .select(
            F.lit(dataset).alias("dataset"),
            F.col(rules.key).cast("string").alias("record_key"),
            failed_rule_names(rules).alias("failed_rules"),
            F.to_json(F.struct(*[F.col(c) for c in prepared.columns])).alias("record"),
        )
        .withColumn("quarantined_at", F.current_timestamp())
    )
