import datetime as dt

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("retailq-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Serverless runs with ANSI mode on; test under the same rules.
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    yield session
    session.stop()


def make_df(spark, schema: str, rows: list[dict]):
    """DataFrame from dicts; columns missing from a dict are NULL."""
    names = [part.strip().split(" ")[0].strip("`") for part in schema.split(",")]
    return spark.createDataFrame([tuple(r.get(n) for n in names) for r in rows], schema)


def ts(value: str) -> dt.datetime:
    return dt.datetime.fromisoformat(value)


BRONZE_TRANSACTIONS = (
    "transaction_id string, opportunity_name string, product_id string, store_id string, "
    "quantity string, selling_price string, discount_amount string, "
    "transaction_timestamp string, payment_mode string, sales_channel string, "
    "_source_file string, _ingested_at timestamp"
)

SF_OPPORTUNITY = (
    "Id string, IsDeleted boolean, AccountId string, Name string, Description string, "
    "StageName string, Amount double, Probability double, CloseDate date, Type string, "
    "NextStep string, LeadSource string, IsClosed boolean, IsWon boolean, "
    "ForecastCategory string, OwnerId string, CreatedDate timestamp, LastModifiedDate timestamp"
)

SF_ACCOUNT = (
    "Id string, IsDeleted boolean, Name string, Type string, ParentId string, "
    "BillingStreet string, BillingCity string, BillingState string, BillingPostalCode string, "
    "BillingCountry string, ShippingStreet string, ShippingCity string, ShippingState string, "
    "ShippingPostalCode string, ShippingCountry string, Phone string, Website string, "
    "Industry string, AnnualRevenue double, NumberOfEmployees int, Description string, "
    "__START_AT timestamp, __END_AT timestamp"
)

PG_PRODUCT = (
    "product_id string, product_name string, category string, subcategory string, "
    "brand string, supplier_name string, unit_price double, launch_date date, "
    "is_active boolean, updated_at timestamp, __START_AT timestamp, __END_AT timestamp"
)

PG_INVENTORY = (
    "inventory_id string, product_id string, store_id string, stock_quantity int, "
    "reorder_level int, warehouse_location string, last_stock_update timestamp"
)


def tx_row(**overrides) -> dict:
    """A valid raw transaction; override fields to make it invalid."""
    row = {
        "transaction_id": "T1",
        "opportunity_name": "Acme Q1 Deal",
        "product_id": "P1",
        "store_id": "S1",
        "quantity": "2",
        "selling_price": "100.50",
        "discount_amount": "1.00",
        "transaction_timestamp": "15-Jan-2025 02.30.00 PM",
        "payment_mode": "UPI",
        "sales_channel": "Online",
        "_source_file": "file1.csv",
        "_ingested_at": ts("2025-01-16 00:00:00"),
    }
    row.update(overrides)
    return row
