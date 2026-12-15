"""Quarantine: every row a hard quality rule removed from Silver, with the reason.

expect_or_drop on its own only counts dropped rows. This table keeps the rows
themselves, so they can be inspected, fixed at the source and reprocessed.
It applies the same prepare_* functions and the same rules as Silver, so the two
tables are exact complements of each other.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from retailq import silver
from retailq.quality import RULES, quarantine
from retailq.tables import Tables

T = Tables.from_spark(spark)


@dp.materialized_view(
    name=T.quality("quarantine"),
    comment=(
        "Rows rejected by hard quality rules. dataset + record_key identify the row, "
        "failed_rules lists the rules it broke, record holds the row as JSON."
    ),
    table_properties={"quality": "quarantine"},
)
def quarantine_rows():
    sources = {
        "transactions": silver.prepare_transactions(spark.read.table(T.bronze("transactions"))),
        "opportunity": silver.prepare_opportunity(spark.read.table(T.sf_opportunity)),
        "account": silver.prepare_account(spark.read.table(T.sf_account)),
        "product_catalog": silver.prepare_product_catalog(spark.read.table(T.pg_product_catalog)),
        "inventory": silver.prepare_inventory(spark.read.table(T.pg_inventory)),
    }
    parts = [quarantine(df, name, RULES[name]) for name, df in sources.items()]
    return reduce(DataFrame.unionByName, parts)
