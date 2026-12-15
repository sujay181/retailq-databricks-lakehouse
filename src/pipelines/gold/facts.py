"""Gold: fact tables."""

from pyspark import pipelines as dp

from retailq.gold import build_fact_inventory, build_fact_sales
from retailq.tables import Tables

T = Tables.from_spark(spark)


@dp.materialized_view(
    name=T.gold("fact_sales"),
    comment=(
        "Grain: one row per transaction_id. Measures: quantity, gross_amount "
        "(quantity * selling_price), discount_amount, net_amount (gross - discount). "
        "product_sk and customer_sk point at the dimension version valid at "
        "transaction_timestamp; -1 means no match."
    ),
    cluster_by=["transaction_date"],
    table_properties={"quality": "gold"},
)
def fact_sales():
    return build_fact_sales(
        transactions=spark.read.table(T.silver("transactions")),
        opportunity=spark.read.table(T.silver("opportunity")),
        dim_product=spark.read.table(T.gold("dim_product")),
        dim_customer=spark.read.table(T.gold("dim_customer")),
    )


@dp.materialized_view(
    name=T.gold("fact_inventory"),
    comment="Grain: one row per inventory_id (product and store) as of snapshot_date.",
    table_properties={"quality": "gold"},
)
def fact_inventory():
    return build_fact_inventory(
        inventory=spark.read.table(T.silver("inventory")),
        dim_product=spark.read.table(T.gold("dim_product")),
    )
