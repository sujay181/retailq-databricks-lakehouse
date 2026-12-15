import pytest

from retailq.deploy import SCHEMAS, grant_statements, render_metric_view, setup_statements


def test_setup_creates_every_schema_idempotently():
    stmts = setup_statements("retail_s_dev")
    assert len(stmts) == len(SCHEMAS)
    assert all(s.startswith("CREATE SCHEMA IF NOT EXISTS `retail_s_dev`.") for s in stmts)


def test_render_metric_view_substitutes_catalog():
    sql = render_metric_view('source: "{{catalog}}.retail_gold.fact_sales"\n', "retail_s")
    assert sql.startswith("CREATE OR REPLACE VIEW `retail_s`.retail_semantic.retail_metrics")
    assert "retail_s.retail_gold.fact_sales" in sql
    assert "{{" not in sql


def test_render_metric_view_rejects_unknown_placeholders():
    with pytest.raises(ValueError):
        render_metric_view("source: {{schema}}.x", "retail_s")


@pytest.mark.parametrize("bad", ["retail-s", "x; DROP CATALOG y", "", "1abc"])
def test_catalog_names_are_validated(bad):
    with pytest.raises(ValueError):
        setup_statements(bad)


def test_analysts_never_get_silver_or_quality():
    stmts = grant_statements("retail_s", "analysts", "engineers")
    analyst = [s for s in stmts if s.endswith("`analysts`")]
    assert not any(
        "retail_silver" in s or "retail_quality" in s or "blob_bronze" in s for s in analyst
    )
    assert any("retail_gold" in s for s in analyst)
    assert not any("MODIFY" in s or "ALL PRIVILEGES" in s for s in stmts)
