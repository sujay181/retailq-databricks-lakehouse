"""Silver: Salesforce accounts with full SCD Type 2 history (materialized view)."""

from pyspark import pipelines as dp

from retailq.quality import RULES, hard_expectations, warn_expectations
from retailq.silver import prepare_account
from retailq.tables import Tables

T = Tables.from_spark(spark)
RULESET = RULES["account"]


@dp.materialized_view(
    name=T.silver("account_scd"),
    comment=(
        "Every version of every Salesforce account. source_start_at / source_end_at are "
        "the Lakeflow Connect version boundaries; is_current marks the latest version. "
        "Holds contact details, so analysts are not granted access to this schema."
    ),
    table_properties={"quality": "silver", "contains_pii": "true"},
)
@dp.expect_all_or_drop(hard_expectations(RULESET))
@dp.expect_all(warn_expectations(RULESET))
def account_scd():
    return prepare_account(spark.read.table(T.sf_account))
