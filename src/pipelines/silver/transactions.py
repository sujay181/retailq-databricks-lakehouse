"""Silver: typed, validated and de-duplicated transactions (streaming table).

Bronze transactions are append-only, so this layer reads them as a stream and only
processes new rows on each update.
"""

from pyspark import pipelines as dp

from retailq.quality import RULES, hard_expectations, warn_expectations
from retailq.silver import prepare_transactions
from retailq.tables import Tables

T = Tables.from_spark(spark)
RULESET = RULES["transactions"]

# How long a transaction_id is remembered for de-duplication. A file re-uploaded
# within this window is ignored; anything later is caught by the fact_sales backstop.
DEDUP_WINDOW = "7 days"


@dp.temporary_view(name="transactions_validated")
@dp.expect_all_or_drop(hard_expectations(RULESET))
@dp.expect_all(warn_expectations(RULESET))
def transactions_validated():
    # Rules run before de-duplication, so an invalid copy of a row can never
    # displace a valid one.
    return prepare_transactions(spark.readStream.table(T.bronze("transactions")))


@dp.table(
    name=T.silver("transactions"),
    comment="One row per POS transaction line that passed every hard quality rule.",
    cluster_by=["transaction_date"],
    table_properties={"quality": "silver"},
)
def transactions():
    return (
        spark.readStream.table("transactions_validated")
        .withWatermark("_ingested_at", DEDUP_WINDOW)
        .dropDuplicatesWithinWatermark(["transaction_id"])
    )
