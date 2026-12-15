from decimal import Decimal

import pytest
from conftest import (
    BRONZE_TRANSACTIONS,
    PG_INVENTORY,
    PG_PRODUCT,
    SF_ACCOUNT,
    SF_OPPORTUNITY,
    make_df,
    ts,
    tx_row,
)

from retailq.gold import (
    FACT_SALES_COLUMNS,
    ambiguous_opportunity_keys,
    build_dim_calendar,
    build_dim_customer,
    build_dim_product,
    build_fact_inventory,
    build_fact_sales,
    opportunity_lookup,
)
from retailq.scd import UNKNOWN_SK
from retailq.silver import (
    prepare_account,
    prepare_inventory,
    prepare_opportunity,
    prepare_product_catalog,
    prepare_transactions,
)


@pytest.fixture
def opportunity(spark):
    rows = [
        {"Id": "O1", "AccountId": "A1", "Name": "Acme Q1 Deal", "StageName": "Closed Won"},
        # Same name as O1 but deleted: must not make the name ambiguous.
        {"Id": "O1-old", "AccountId": "A9", "Name": "acme q1 deal", "IsDeleted": True},
        # Two live opportunities share this name: ambiguous, must not be joined.
        {"Id": "O2", "AccountId": "A2", "Name": "Shared Name"},
        {"Id": "O3", "AccountId": "A3", "Name": "shared  name"},
    ]
    return prepare_opportunity(make_df(spark, SF_OPPORTUNITY, rows))


@pytest.fixture
def dim_product(spark):
    rows = [
        {
            "product_id": "P1",
            "product_name": "phone",
            "category": "mobiles",
            "brand": "x",
            "unit_price": 100.0,
            "__START_AT": ts("2025-03-01 00:00:00"),
            "__END_AT": ts("2025-06-01 00:00:00"),
        },
        {
            "product_id": "P1",
            "product_name": "phone",
            "category": "smartphones",
            "brand": "x",
            "unit_price": 90.0,
            "__START_AT": ts("2025-06-01 00:00:00"),
        },
    ]
    return build_dim_product(prepare_product_catalog(make_df(spark, PG_PRODUCT, rows)))


@pytest.fixture
def dim_customer(spark):
    rows = [{"Id": "A1", "Name": "Acme", "Type": "Retail", "__START_AT": ts("2025-02-01 00:00:00")}]
    return build_dim_customer(prepare_account(make_df(spark, SF_ACCOUNT, rows)))


@pytest.fixture
def transactions(spark):
    rows = [
        tx_row(transaction_id="T1", transaction_timestamp="10-Jan-2025 10.00.00 AM"),
        # The same file uploaded again a week later: must not double count.
        tx_row(
            transaction_id="T1",
            transaction_timestamp="10-Jan-2025 10.00.00 AM",
            _source_file="file1_copy.csv",
            _ingested_at=ts("2025-01-23 00:00:00"),
        ),
        tx_row(transaction_id="T2", transaction_timestamp="01-Jul-2025 10.00.00 AM"),
        tx_row(transaction_id="T3", opportunity_name="Shared Name", product_id="NOPE"),
    ]
    return prepare_transactions(make_df(spark, BRONZE_TRANSACTIONS, rows))


def test_opportunity_lookup_only_keeps_unambiguous_live_names(opportunity):
    lookup = {
        r.opportunity_key: r.opportunity_id for r in opportunity_lookup(opportunity).collect()
    }
    assert lookup == {"ACME Q1 DEAL": "O1"}
    ambiguous = [r.opportunity_key for r in ambiguous_opportunity_keys(opportunity).collect()]
    assert ambiguous == ["SHARED NAME"]


def test_fact_sales_grain_and_columns(transactions, opportunity, dim_product, dim_customer):
    fact = build_fact_sales(transactions, opportunity, dim_product, dim_customer)
    assert fact.columns == FACT_SALES_COLUMNS
    ids = [r.transaction_id for r in fact.collect()]
    assert sorted(ids) == ["T1", "T2", "T3"]  # one row per transaction, nothing lost


def test_fact_sales_uses_product_version_valid_at_sale_time(
    transactions, opportunity, dim_product, dim_customer
):
    fact = build_fact_sales(transactions, opportunity, dim_product, dim_customer)
    by_sk = {r.product_sk: r for r in dim_product.collect()}
    rows = {r.transaction_id: r for r in fact.collect()}
    # T1 was sold before the first product version was ingested: falls to version 1.
    assert by_sk[rows["T1"].product_sk].category == "Mobiles"
    assert by_sk[rows["T2"].product_sk].category == "Smartphones"


def test_fact_sales_unmatched_keys_point_to_unknown_member(
    transactions, opportunity, dim_product, dim_customer
):
    rows = {
        r.transaction_id: r
        for r in build_fact_sales(transactions, opportunity, dim_product, dim_customer).collect()
    }
    assert rows["T3"].product_sk == UNKNOWN_SK
    assert rows["T3"].customer_sk == UNKNOWN_SK
    assert rows["T3"].opportunity_id is None  # ambiguous name is not guessed
    assert rows["T1"].customer_id == "A1"
    assert rows["T1"].customer_sk != UNKNOWN_SK


def test_fact_sales_revenue_is_net_of_discount(
    transactions, opportunity, dim_product, dim_customer
):
    fact = build_fact_sales(transactions, opportunity, dim_product, dim_customer)
    total = sum(r.net_amount for r in fact.collect())
    assert total == Decimal("600.00")  # 3 transactions * (2 * 100.50 - 1.00)


def test_dim_calendar_range_follows_the_data(transactions):
    cal = build_dim_calendar(transactions)
    dates = [r.date for r in cal.orderBy("date").collect()]
    assert str(dates[0]) == "2025-01-01"
    assert str(dates[-1]) == "2026-12-31"
    first = cal.orderBy("date").first()
    assert first.date_key == 20250101
    assert first.day_of_week_name == "Wednesday"


def test_fact_inventory_links_current_product_version(spark, dim_product):
    inv = prepare_inventory(
        make_df(
            spark,
            PG_INVENTORY,
            [{"inventory_id": "I1", "product_id": "P1", "stock_quantity": 0, "reorder_level": 3}],
        )
    )
    row = build_fact_inventory(inv, dim_product).first()
    current = [
        r.product_sk for r in dim_product.collect() if r.is_current and r.product_sk != UNKNOWN_SK
    ]
    assert row.product_sk == current[0]
    assert row.inventory_status == "OUT_OF_STOCK"
