"""Silver: product catalog with full SCD Type 2 history (materialized view)."""

from pyspark import pipelines as dp

from retailq.quality import RULES, hard_expectations, warn_expectations
from retailq.silver import prepare_product_catalog
from retailq.tables import Tables

T = Tables.from_spark(spark)
RULESET = RULES["product_catalog"]


@dp.materialized_view(
    name=T.silver("product_catalog_scd"),
    comment=(
        "Every version of every product. is_active is the business flag from the source "
        "(still on sale); is_current marks the latest version of the row."
    ),
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(hard_expectations(RULESET))
@dp.expect_all(warn_expectations(RULESET))
def product_catalog_scd():
    return prepare_product_catalog(spark.read.table(T.pg_product_catalog))
