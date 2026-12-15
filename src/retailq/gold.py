"""Silver -> Gold: star schema for sales analytics.

fact_sales grain: one row per transaction_id. Every join below is built so it cannot
multiply rows (unique-name bridge to opportunities, point-in-time joins to SCD2
dimensions), and the dq_checks dataset fails the pipeline if the grain is ever broken.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from retailq.scd import UNKNOWN_SK, add_validity, as_of, surrogate_key, with_unknown_member

FACT_SALES_COLUMNS = [
    "transaction_id",
    "transaction_timestamp",
    "transaction_date",
    "product_sk",
    "customer_sk",
    "product_id",
    "customer_id",
    "opportunity_id",
    "store_id",
    "payment_mode",
    "sales_channel",
    "opportunity_stage",
    "quantity",
    "selling_price",
    "gross_amount",
    "discount_amount",
    "net_amount",
]


def latest_per_key(df: DataFrame, key: str, order_by: list[str]) -> DataFrame:
    """Keep one row per key: the first by `order_by` (descending)."""
    w = Window.partitionBy(key).orderBy(*[F.col(c).desc_nulls_last() for c in order_by])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# --------------------------------------------------------------------------- dimensions


def build_dim_customer(account_scd: DataFrame) -> DataFrame:
    """SCD2 customer dimension. Contact details (phone, street, postal code) are left in
    Silver on purpose: analytics does not need them, so Gold carries no direct PII."""
    versions = add_validity(account_scd, key="id")
    dim = versions.select(
        surrogate_key("id", "valid_from").alias("customer_sk"),
        F.col("id").alias("customer_id"),
        "customer_name",
        "customer_type",
        "billing_city",
        "billing_state",
        "billing_country",
        "industry",
        "annual_revenue",
        "number_of_employees",
        "is_deleted",
        "valid_from",
        "valid_to",
        "is_current",
    )
    return with_unknown_member(dim, "customer_sk", {"customer_name": "UNKNOWN"})


def build_dim_product(product_scd: DataFrame) -> DataFrame:
    """SCD2 product dimension: lets revenue be analysed with the price and category a
    product had on the day it was sold."""
    versions = add_validity(product_scd, key="product_id")
    dim = versions.select(
        surrogate_key("product_id", "valid_from").alias("product_sk"),
        "product_id",
        "product_name",
        "category",
        "subcategory",
        "brand",
        "supplier_name",
        "unit_price",
        "launch_date",
        "is_active",
        "valid_from",
        "valid_to",
        "is_current",
    )
    return with_unknown_member(
        dim,
        "product_sk",
        {"product_name": "Unknown", "category": "Unknown", "brand": "Unknown"},
    )


def build_dim_calendar(transactions: DataFrame) -> DataFrame:
    """Calendar covering 1 Jan of the first sales year to 31 Dec of the year after the
    last sale, so the range grows with the data instead of being hard-coded."""
    bounds = transactions.agg(
        F.coalesce(F.min("transaction_date"), F.current_date()).alias("lo"),
        F.coalesce(F.max("transaction_date"), F.current_date()).alias("hi"),
    )
    dates = bounds.select(
        F.explode(
            F.expr("sequence(trunc(lo, 'year'), make_date(year(hi) + 1, 12, 31), interval 1 day)")
        ).alias("date")
    )
    d = F.col("date")
    return dates.select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
        d,
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.date_format(d, "MMMM").alias("month_name"),
        F.date_format(d, "MMM").alias("month_short_name"),
        F.weekofyear(d).alias("week_of_year"),
        F.dayofmonth(d).alias("day_of_month"),
        F.dayofweek(d).alias("day_of_week"),
        F.date_format(d, "EEEE").alias("day_of_week_name"),
        F.date_format(d, "EEE").alias("day_of_week_short_name"),
        F.dayofyear(d).alias("day_of_year"),
        F.dayofweek(d).isin(1, 7).alias("is_weekend"),
        F.concat(F.year(d), F.lit("-Q"), F.quarter(d)).alias("year_quarter"),
        F.date_format(d, "yyyy-MM").alias("year_month"),
        F.last_day(d).alias("last_day_of_month"),
        (d == F.last_day(d)).alias("is_last_day_of_month"),
        (d == F.trunc(d, "month")).alias("is_first_day_of_month"),
    )


# --------------------------------------------------------------- opportunity bridge


def opportunity_lookup(opportunity: DataFrame) -> DataFrame:
    """Map a normalised opportunity name to exactly one live opportunity.

    The POS export only carries the opportunity *name*, not its Salesforce Id. Names are
    not unique in Salesforce, and a plain name join would duplicate a sale once per
    matching opportunity. Only names that resolve to a single opportunity are joined;
    ambiguous names are reported by dq_checks instead of silently inflating revenue.
    """
    live = opportunity.where(~F.col("is_deleted") & F.col("opportunity_key").isNotNull())
    counts = live.groupBy("opportunity_key").agg(F.count("*").alias("_n"))
    return live.join(counts.where("_n = 1"), "opportunity_key").select(
        "opportunity_key",
        F.col("id").alias("opportunity_id"),
        "account_id",
        F.col("stage_name").alias("opportunity_stage"),
    )


def ambiguous_opportunity_keys(opportunity: DataFrame) -> DataFrame:
    live = opportunity.where(~F.col("is_deleted") & F.col("opportunity_key").isNotNull())
    return live.groupBy("opportunity_key").agg(F.count("*").alias("matches")).where("matches > 1")


# ------------------------------------------------------------------------------ facts


def build_fact_sales(
    transactions: DataFrame,
    opportunity: DataFrame,
    dim_product: DataFrame,
    dim_customer: DataFrame,
) -> DataFrame:
    # Silver already removes duplicates within a 7-day window; this is the backstop for
    # a file re-uploaded later than that.
    t = latest_per_key(transactions, "transaction_id", ["_ingested_at", "_source_file"]).alias("t")
    o = opportunity_lookup(opportunity).alias("o")
    p = dim_product.where(F.col("product_sk") != UNKNOWN_SK).alias("p")
    c = dim_customer.where(F.col("customer_sk") != UNKNOWN_SK).alias("c")
    ts = F.col("t.transaction_timestamp")

    joined = (
        t.join(o, F.col("t.opportunity_key") == F.col("o.opportunity_key"), "left")
        .join(p, (F.col("t.product_id") == F.col("p.product_id")) & as_of(ts, "p"), "left")
        .join(c, (F.col("o.account_id") == F.col("c.customer_id")) & as_of(ts, "c"), "left")
    )
    return joined.select(
        F.col("t.transaction_id").alias("transaction_id"),
        ts.alias("transaction_timestamp"),
        F.col("t.transaction_date").alias("transaction_date"),
        F.coalesce(F.col("p.product_sk"), F.lit(UNKNOWN_SK)).cast("bigint").alias("product_sk"),
        F.coalesce(F.col("c.customer_sk"), F.lit(UNKNOWN_SK)).cast("bigint").alias("customer_sk"),
        F.col("t.product_id").alias("product_id"),
        F.col("o.account_id").alias("customer_id"),
        F.col("o.opportunity_id").alias("opportunity_id"),
        F.col("t.store_id").alias("store_id"),
        F.col("t.payment_mode").alias("payment_mode"),
        F.col("t.sales_channel").alias("sales_channel"),
        F.col("o.opportunity_stage").alias("opportunity_stage"),
        F.col("t.quantity").alias("quantity"),
        F.col("t.selling_price").alias("selling_price"),
        F.col("t.gross_amount").alias("gross_amount"),
        F.col("t.discount_amount").alias("discount_amount"),
        F.col("t.net_amount").alias("net_amount"),
    )


def build_fact_inventory(inventory: DataFrame, dim_product: DataFrame) -> DataFrame:
    """Daily inventory snapshot keyed to the current product version."""
    current = dim_product.where(F.col("is_current") & (F.col("product_sk") != UNKNOWN_SK)).select(
        "product_id", "product_sk"
    )
    return inventory.join(current, "product_id", "left").select(
        F.current_date().alias("snapshot_date"),
        "inventory_id",
        F.coalesce(F.col("product_sk"), F.lit(UNKNOWN_SK)).cast("bigint").alias("product_sk"),
        "product_id",
        "store_id",
        "stock_quantity",
        "reorder_level",
        "inventory_status",
        "warehouse_location",
        "last_stock_update",
    )
