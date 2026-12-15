"""Guards on the semantic layer: the metric view and the dashboard must agree on what
revenue means, and may only reference columns the Gold tables actually have."""

import json
import re
from pathlib import Path

import pytest
import yaml
from conftest import BRONZE_TRANSACTIONS, PG_PRODUCT, SF_ACCOUNT, make_df

from retailq.deploy import render_metric_view
from retailq.gold import (
    FACT_SALES_COLUMNS,
    build_dim_calendar,
    build_dim_customer,
    build_dim_product,
)
from retailq.silver import prepare_account, prepare_product_catalog, prepare_transactions

ROOT = Path(__file__).resolve().parents[1]
METRIC_VIEW = ROOT / "src/semantic/metric_view.yaml"
DASHBOARD = ROOT / "dashboard/Retail_Sales_Performance_Dashboard.lvdash.json"


@pytest.fixture(scope="module")
def metric_view():
    sql = render_metric_view(METRIC_VIEW.read_text(), "retail_s")
    body = sql.split("$$")[1]
    return yaml.safe_load(body)


@pytest.fixture(scope="module")
def dashboard():
    return json.loads(DASHBOARD.read_text())


@pytest.fixture(scope="module")
def gold_columns(spark):
    return {
        "source": set(FACT_SALES_COLUMNS),
        "product": set(
            build_dim_product(prepare_product_catalog(make_df(spark, PG_PRODUCT, []))).columns
        ),
        "customer": set(
            build_dim_customer(prepare_account(make_df(spark, SF_ACCOUNT, []))).columns
        ),
        "calendar": set(
            build_dim_calendar(
                prepare_transactions(make_df(spark, BRONZE_TRANSACTIONS, []))
            ).columns
        ),
    }


def _join_on(join: dict) -> str:
    # PyYAML follows YAML 1.1, where the bare key `on` parses as boolean True.
    return join.get("on", join.get(True))


def _measures(mv):
    return {m["name"]: m["expr"] for m in mv["measures"]}


def test_metric_view_names_are_unique(metric_view):
    names = [d["name"] for d in metric_view["dimensions"]] + [
        m["name"] for m in metric_view["measures"]
    ]
    assert len(names) == len(set(names))


def test_metric_view_only_references_existing_columns(metric_view, gold_columns):
    exprs = [d["expr"] for d in metric_view["dimensions"]] + list(_measures(metric_view).values())
    exprs += [_join_on(j) for j in metric_view["joins"]]
    for expr in exprs:
        for alias, col in re.findall(r"\b(source|product|customer|calendar)\.(\w+)", expr):
            assert col in gold_columns[alias], f"{alias}.{col} does not exist ({expr})"
        bare = re.sub(r"\b\w+\.\w+", "", expr)
        for word in re.findall(r"\b[a-z_]+\b", bare):
            if word not in {"distinct", "nullif"}:
                assert word in gold_columns["source"], f"{word} is not a fact_sales column ({expr})"


def test_metric_view_joins_on_surrogate_keys(metric_view):
    on = {j["name"]: _join_on(j) for j in metric_view["joins"]}
    assert on["product"] == "source.product_sk = product.product_sk"
    assert on["customer"] == "source.customer_sk = customer.customer_sk"


def test_revenue_is_net_of_discount(metric_view):
    assert _measures(metric_view)["Total Revenue"] == "SUM(net_amount)"


def test_dashboard_and_metric_view_define_kpis_the_same_way(metric_view, dashboard):
    mv = _measures(metric_view)
    fact = next(d for d in dashboard["datasets"] if d["name"] == "fact_sales")["config"]
    dash = {m["name"]: m["expr"] for m in fact["measures"]}
    assert dash["total_revenue"] == mv["Total Revenue"]
    assert dash["gross_sales"] == mv["Gross Sales"]
    assert dash["total_discount"] == mv["Total Discount"]
    assert dash["total_quantity"] == mv["Total Quantity Sold"]
    assert dash["transaction_count"] == mv["Transaction Count"]
    assert dash["avg_order_value"] == mv["Average Transaction Value"]


def test_dashboard_measures_only_use_fact_columns(dashboard):
    fact = next(d for d in dashboard["datasets"] if d["name"] == "fact_sales")["config"]
    for m in fact["measures"]:
        for word in re.findall(r"\b[a-z_]+\b", m["expr"]):
            assert word in FACT_SALES_COLUMNS, f"{m['name']} uses unknown column {word}"


def test_dashboard_joins_products_on_surrogate_key(dashboard):
    rels = [
        r
        for g in dashboard["relationshipGraphs"]
        for r in g["relationships"]
        if r["to"] == "Products"
    ]
    assert rels and all("product_sk" in r["on"] for r in rels)


def test_dashboard_widgets_reference_existing_measures(dashboard):
    defined = {
        f"`{d['displayName'].replace(' ', '_')}`.`{m['name']}`"
        for d in dashboard["datasets"]
        for m in d["config"].get("measures", [])
    }
    for page in dashboard["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                for f in q["query"]["fields"]:
                    for ref in re.findall(r"MEASURE\((`[^`]+`\.`[^`]+`)\)", f["expression"]):
                        assert ref in defined, f"{item['widget']['name']} uses missing {ref}"
