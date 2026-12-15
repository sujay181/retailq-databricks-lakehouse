"""Table-level checks: grain, reconciliation, unmatched keys, freshness.

One row per check. A failed critical check fails the pipeline update, so the job stops
before the semantic layer and dashboard refresh and nobody sees wrong numbers.
A failed warning is recorded in this table and the pipeline event log.
"""

from pyspark import pipelines as dp

from retailq import checks
from retailq.gold import ambiguous_opportunity_keys
from retailq.tables import Tables

T = Tables.from_spark(spark)
FRESHNESS_DAYS = int(spark.conf.get("retailq.freshness_days", "30"))


@dp.materialized_view(
    name=T.quality("dq_checks"),
    comment="Result of each table-level data-quality check for the latest pipeline update.",
    table_properties={"quality": "quarantine"},
)
@dp.expect_or_fail("critical_checks_pass", "severity <> 'critical' OR passed")
@dp.expect("warning_checks_pass", "passed")
def dq_checks():
    bronze_tx = spark.read.table(T.bronze("transactions"))
    silver_tx = spark.read.table(T.silver("transactions"))
    opportunity = spark.read.table(T.silver("opportunity"))
    quarantined = spark.read.table(T.quality("quarantine")).where("dataset = 'transactions'")
    fact = spark.read.table(T.gold("fact_sales"))
    dim_product = spark.read.table(T.gold("dim_product"))
    dim_customer = spark.read.table(T.gold("dim_customer"))

    return checks.combine(
        [
            checks.check_unique(fact, "transaction_id", "fact_sales_grain"),
            checks.check_unique(dim_product, "product_sk", "dim_product_key_unique"),
            checks.check_unique(dim_customer, "customer_sk", "dim_customer_key_unique"),
            checks.check_all_accounted_for(
                bronze_tx, silver_tx, quarantined, "transaction_id", "transactions_reconciled"
            ),
            checks.check_unknown_members(fact, "product_sk", "fact_sales_unknown_product"),
            checks.check_unknown_members(fact, "customer_sk", "fact_sales_unknown_customer"),
            checks.check_ambiguous_names(
                ambiguous_opportunity_keys(opportunity), "ambiguous_opportunity_names"
            ),
            checks.check_freshness(
                silver_tx, "transaction_timestamp", FRESHNESS_DAYS, "transactions_freshness"
            ),
        ]
    )
