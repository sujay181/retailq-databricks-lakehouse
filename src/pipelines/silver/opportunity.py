"""Silver: Salesforce opportunities (materialized view).

Lakeflow Connect applies source changes to the Bronze table with MERGE. A streaming
read only accepts appends and stops on the first update, so this is a batch read in a
materialized view, which recomputes from the current state of Bronze.
"""

from pyspark import pipelines as dp

from retailq.quality import RULES, hard_expectations, warn_expectations
from retailq.silver import prepare_opportunity
from retailq.tables import Tables

T = Tables.from_spark(spark)
RULESET = RULES["opportunity"]


@dp.materialized_view(
    name=T.silver("opportunity"),
    comment="Salesforce opportunities, current state (SCD Type 1), with deal_size band.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(hard_expectations(RULESET))
@dp.expect_all(warn_expectations(RULESET))
def opportunity():
    return prepare_opportunity(spark.read.table(T.sf_opportunity))
