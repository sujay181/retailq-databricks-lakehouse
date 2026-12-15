from decimal import Decimal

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

from retailq.silver import (
    prepare_account,
    prepare_inventory,
    prepare_opportunity,
    prepare_product_catalog,
    prepare_transactions,
)


def test_prepare_transactions_types_and_amounts(spark):
    out = prepare_transactions(make_df(spark, BRONZE_TRANSACTIONS, [tx_row()])).first()
    assert out.quantity == 2
    assert out.selling_price == Decimal("100.50")
    assert out.gross_amount == Decimal("201.00")
    assert out.discount_amount == Decimal("1.00")
    assert out.net_amount == Decimal("200.00")
    assert out.transaction_timestamp == ts("2025-01-15 14:30:00")
    assert str(out.transaction_date) == "2025-01-15"
    assert out.opportunity_key == "ACME Q1 DEAL"


def test_money_keeps_decimals(spark):
    """The old pipeline cast prices to INT and lost the paise/cents."""
    out = prepare_transactions(
        make_df(spark, BRONZE_TRANSACTIONS, [tx_row(selling_price="19.99", quantity="3")])
    ).first()
    assert out.gross_amount == Decimal("59.97")


def test_blank_discount_is_zero_but_garbage_discount_is_null(spark):
    rows = [
        tx_row(transaction_id="A", discount_amount="  "),
        tx_row(transaction_id="B", discount_amount="n/a"),
    ]
    out = {
        r.transaction_id: r
        for r in prepare_transactions(make_df(spark, BRONZE_TRANSACTIONS, rows)).collect()
    }
    assert out["A"].discount_amount == Decimal("0.00")
    assert out["B"].discount_amount is None


def test_unparseable_values_become_null_not_errors(spark):
    row = tx_row(quantity="two", transaction_timestamp="yesterday")
    out = prepare_transactions(make_df(spark, BRONZE_TRANSACTIONS, [row])).first()
    assert out.quantity is None
    assert out.transaction_timestamp is None
    assert out.gross_amount is None


def test_deal_size_bands_and_null_amount(spark):
    rows = [
        {"Id": "1", "Amount": 150000.0},
        {"Id": "2", "Amount": 30000.0},
        {"Id": "3", "Amount": 100.0},
        {"Id": "4", "Amount": None},
    ]
    out = {
        r.id: r.deal_size
        for r in prepare_opportunity(make_df(spark, SF_OPPORTUNITY, rows)).collect()
    }
    assert out == {"1": "ENTERPRISE", "2": "MID_MARKET", "3": "SMALL", "4": "UNKNOWN"}


def test_account_keeps_all_versions_and_flags_current(spark):
    rows = [
        {
            "Id": "A1",
            "Name": " acme ",
            "__START_AT": ts("2025-01-01 00:00:00"),
            "__END_AT": ts("2025-06-01 00:00:00"),
        },
        {"Id": "A1", "Name": "acme corp", "__START_AT": ts("2025-06-01 00:00:00")},
    ]
    out = prepare_account(make_df(spark, SF_ACCOUNT, rows)).orderBy("source_start_at").collect()
    assert [r.is_current for r in out] == [False, True]
    assert out[0].customer_name == "ACME"
    assert out[0].industry == "UNKNOWN"


def test_product_catalog_keeps_history_and_removes_duplicate_versions(spark):
    v1 = {
        "product_id": "P1",
        "product_name": "old name",
        "category": "audio",
        "brand": "x",
        "unit_price": 10.0,
        "updated_at": ts("2025-01-01 00:00:00"),
        "__START_AT": ts("2025-01-01 00:00:00"),
        "__END_AT": ts("2025-03-01 00:00:00"),
    }
    v1_dupe = {**v1, "product_name": "stale copy", "updated_at": ts("2024-12-31 00:00:00")}
    v2 = {
        **v1,
        "product_name": "new name",
        "__START_AT": ts("2025-03-01 00:00:00"),
        "__END_AT": None,
    }
    out = (
        prepare_product_catalog(make_df(spark, PG_PRODUCT, [v1, v1_dupe, v2]))
        .orderBy("source_start_at")
        .collect()
    )
    assert [r.product_name for r in out] == ["Old Name", "New Name"]
    assert [r.is_current for r in out] == [False, True]
    assert out[0].is_active is False  # NULL business flag defaults to false


def test_inventory_status(spark):
    rows = [
        {"inventory_id": "1", "stock_quantity": 0, "reorder_level": 5},
        {"inventory_id": "2", "stock_quantity": 3, "reorder_level": 5},
        {"inventory_id": "3", "stock_quantity": 9, "reorder_level": 5},
    ]
    out = {
        r.inventory_id: r.inventory_status
        for r in prepare_inventory(make_df(spark, PG_INVENTORY, rows)).collect()
    }
    assert out == {"1": "OUT_OF_STOCK", "2": "LOW_STOCK", "3": "HEALTHY"}
