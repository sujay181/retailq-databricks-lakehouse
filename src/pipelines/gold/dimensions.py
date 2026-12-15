"""Gold: conformed dimensions for the sales star schema."""

from pyspark import pipelines as dp

from retailq.gold import build_dim_calendar, build_dim_customer, build_dim_product
from retailq.tables import Tables

T = Tables.from_spark(spark)


@dp.materialized_view(
    name=T.gold("dim_customer"),
    comment=(
        "Customer dimension, SCD Type 2: one row per account version. customer_sk is a "
        "deterministic hash of (customer_id, valid_from); customer_sk = -1 is the unknown "
        "member. No direct PII (phone, street, postal code) by design."
    ),
    table_properties={"quality": "gold"},
)
def dim_customer():
    return build_dim_customer(spark.read.table(T.silver("account_scd")))


@dp.materialized_view(
    name=T.gold("dim_product"),
    comment=(
        "Product dimension, SCD Type 2: one row per product version, so sales can be "
        "analysed with the attributes a product had on the day it was sold. "
        "product_sk = -1 is the unknown member."
    ),
    table_properties={"quality": "gold"},
)
def dim_product():
    return build_dim_product(spark.read.table(T.silver("product_catalog_scd")))


@dp.materialized_view(
    name=T.gold("dim_calendar"),
    comment=(
        "One row per date, from the first sales year to the end of the year after the last sale."
    ),
    table_properties={"quality": "gold"},
)
def dim_calendar():
    return build_dim_calendar(spark.read.table(T.silver("transactions")))
