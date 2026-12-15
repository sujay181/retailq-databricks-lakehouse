"""Silver: current inventory per product and store (materialized view)."""

from pyspark import pipelines as dp

from retailq.quality import RULES, hard_expectations, warn_expectations
from retailq.silver import prepare_inventory
from retailq.tables import Tables

T = Tables.from_spark(spark)
RULESET = RULES["inventory"]


@dp.materialized_view(
    name=T.silver("inventory"),
    comment="Current stock per product and store (SCD Type 1) with inventory_status.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(hard_expectations(RULESET))
@dp.expect_all(warn_expectations(RULESET))
def inventory():
    return prepare_inventory(spark.read.table(T.pg_inventory))
