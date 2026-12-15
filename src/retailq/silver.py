"""Bronze -> Silver shaping: rename, type, standardise and derive columns.

Each prepare_* function takes the Bronze DataFrame and returns the Silver shape
*before* quality rules are applied. The same function feeds both the Silver table
(rows that pass) and the quarantine table (rows that fail), so the two can never
disagree about what a row looked like.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from retailq.cleaning import (
    AMOUNT,
    MONEY,
    TRANSACTION_TS_FORMAT,
    clean_string,
    normalize_key,
    safe_cast,
    safe_to_timestamp,
    title_case,
)

# Deal-size bands for Salesforce opportunities (amount in account currency).
ENTERPRISE_DEAL_MIN = 100_000
MID_MARKET_DEAL_MIN = 25_000


def prepare_transactions(bronze: DataFrame) -> DataFrame:
    """Type the raw CSV strings and derive line amounts.

    Works for both batch and streaming DataFrames (column expressions only).
    A blank discount means "no discount" and becomes 0; a discount that is present
    but not a number becomes NULL and fails the discount rule.
    """
    discount_raw = clean_string("discount_amount")
    typed = bronze.select(
        clean_string("transaction_id").alias("transaction_id"),
        clean_string("opportunity_name").alias("opportunity_name"),
        normalize_key("opportunity_name").alias("opportunity_key"),
        clean_string("product_id").alias("product_id"),
        clean_string("store_id").alias("store_id"),
        safe_cast("quantity", "INT").alias("quantity"),
        safe_cast("selling_price", MONEY).alias("selling_price"),
        F.when(discount_raw.isNull(), F.lit(0).cast(MONEY))
        .otherwise(safe_cast("discount_amount", MONEY))
        .alias("discount_amount"),
        safe_to_timestamp("transaction_timestamp", TRANSACTION_TS_FORMAT).alias(
            "transaction_timestamp"
        ),
        clean_string("payment_mode").alias("payment_mode"),
        clean_string("sales_channel").alias("sales_channel"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )
    return (
        typed.withColumn("transaction_date", F.to_date("transaction_timestamp"))
        .withColumn("gross_amount", F.expr(f"try_cast(quantity * selling_price AS {AMOUNT})"))
        .withColumn("net_amount", F.expr(f"try_cast(gross_amount - discount_amount AS {AMOUNT})"))
    )


def deal_size(amount_col: str = "amount"):
    amount = F.col(amount_col)
    return (
        F.when(amount.isNull(), "UNKNOWN")
        .when(amount > ENTERPRISE_DEAL_MIN, "ENTERPRISE")
        .when(amount > MID_MARKET_DEAL_MIN, "MID_MARKET")
        .otherwise("SMALL")
    )


def prepare_opportunity(bronze: DataFrame) -> DataFrame:
    """Salesforce Opportunity (SCD Type 1 in Bronze) to snake_case Silver."""
    return bronze.select(
        F.col("Id").alias("id"),
        F.coalesce(F.col("IsDeleted"), F.lit(False)).alias("is_deleted"),
        F.col("AccountId").alias("account_id"),
        clean_string("Name").alias("name"),
        normalize_key("Name").alias("opportunity_key"),
        F.col("Description").alias("description"),
        clean_string("StageName").alias("stage_name"),
        F.col("Amount").cast("decimal(18,2)").alias("amount"),
        F.col("Probability").cast("decimal(5,2)").alias("probability"),
        F.col("CloseDate").cast("date").alias("close_date"),
        F.col("Type").alias("type"),
        F.col("NextStep").alias("next_step"),
        F.col("LeadSource").alias("lead_source"),
        F.col("IsClosed").alias("is_closed"),
        F.col("IsWon").alias("is_won"),
        F.col("ForecastCategory").alias("forecast_category"),
        F.col("OwnerId").alias("owner_id"),
        F.col("CreatedDate").cast("timestamp").alias("created_date"),
        F.col("LastModifiedDate").cast("timestamp").alias("last_modified_date"),
    ).withColumn("deal_size", deal_size("amount"))


def prepare_account(bronze: DataFrame) -> DataFrame:
    """Salesforce Account (SCD Type 2 in Bronze). Keeps every version.

    __START_AT / __END_AT are the version boundaries written by Lakeflow Connect;
    __END_AT is NULL on the current version.
    """
    return bronze.select(
        F.col("Id").alias("id"),
        F.coalesce(F.col("IsDeleted"), F.lit(False)).alias("is_deleted"),
        F.upper(clean_string("Name")).alias("customer_name"),
        clean_string("Type").alias("customer_type"),
        F.col("ParentId").alias("parent_id"),
        F.col("BillingStreet").alias("billing_street"),
        title_case("BillingCity").alias("billing_city"),
        clean_string("BillingState").alias("billing_state"),
        F.col("BillingPostalCode").alias("billing_postal_code"),
        clean_string("BillingCountry").alias("billing_country"),
        F.col("ShippingStreet").alias("shipping_street"),
        title_case("ShippingCity").alias("shipping_city"),
        clean_string("ShippingState").alias("shipping_state"),
        F.col("ShippingPostalCode").alias("shipping_postal_code"),
        clean_string("ShippingCountry").alias("shipping_country"),
        F.col("Phone").alias("phone"),
        F.col("Website").alias("website"),
        F.coalesce(clean_string("Industry"), F.lit("UNKNOWN")).alias("industry"),
        F.col("AnnualRevenue").cast("decimal(18,2)").alias("annual_revenue"),
        F.col("NumberOfEmployees").cast("int").alias("number_of_employees"),
        F.col("Description").alias("description"),
        F.col("__START_AT").cast("timestamp").alias("source_start_at"),
        F.col("__END_AT").cast("timestamp").alias("source_end_at"),
        F.col("__END_AT").isNull().alias("is_current"),
    )


PRODUCT_TEXT_COLS = ["product_name", "category", "subcategory", "brand", "supplier_name"]


def prepare_product_catalog(bronze: DataFrame) -> DataFrame:
    """Postgres product_catalog (SCD Type 2 in Bronze). Keeps every version.

    `is_active` is the business flag from the source (product still sold);
    `is_current` is the SCD flag (latest version of the row). They mean different things.
    If the source ever sends the same version twice, keep the most recently updated copy.
    """
    one_row_per_version = Window.partitionBy("product_id", "source_start_at").orderBy(
        F.col("updated_at").desc_nulls_last()
    )
    shaped = bronze.select(
        clean_string("product_id").alias("product_id"),
        *[title_case(c).alias(c) for c in PRODUCT_TEXT_COLS],
        F.col("unit_price").cast(MONEY).alias("unit_price"),
        F.col("launch_date").cast("date").alias("launch_date"),
        F.coalesce(F.col("is_active"), F.lit(False)).alias("is_active"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.col("__START_AT").cast("timestamp").alias("source_start_at"),
        F.col("__END_AT").cast("timestamp").alias("source_end_at"),
        F.col("__END_AT").isNull().alias("is_current"),
    )
    return (
        shaped.withColumn("_rn", F.row_number().over(one_row_per_version))
        .where("_rn = 1")
        .drop("_rn")
    )


def inventory_status():
    stock, reorder = F.col("stock_quantity"), F.col("reorder_level")
    return (
        F.when(stock.isNull(), "UNKNOWN")
        .when(stock == 0, "OUT_OF_STOCK")
        .when(stock < reorder, "LOW_STOCK")
        .otherwise("HEALTHY")
    )


def prepare_inventory(bronze: DataFrame) -> DataFrame:
    """Postgres inventory (SCD Type 1 in Bronze): current stock per product and store."""
    return bronze.select(
        clean_string("inventory_id").alias("inventory_id"),
        clean_string("product_id").alias("product_id"),
        clean_string("store_id").alias("store_id"),
        F.col("stock_quantity").cast("int").alias("stock_quantity"),
        F.col("reorder_level").cast("int").alias("reorder_level"),
        F.col("warehouse_location").alias("warehouse_location"),
        F.col("last_stock_update").cast("timestamp").alias("last_stock_update"),
    ).withColumn("inventory_status", inventory_status())
