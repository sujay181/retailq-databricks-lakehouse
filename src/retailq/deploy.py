"""SQL rendering for the job's setup, semantic-layer and grants tasks.

Kept as plain string functions so the generated SQL is unit-tested and reviewed in
code, not typed into the workspace by hand.
"""

import re

SCHEMAS = {
    "blob_bronze": "Raw CSV transactions loaded by Auto Loader",
    "retail_silver": "Cleaned, typed and quality-checked data",
    "retail_quality": "Quarantined rows and data-quality check results",
    "retail_gold": "Star schema for analytics (no direct PII)",
    "retail_semantic": "Metric views: shared KPI definitions",
}

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check_identifier(value: str, what: str) -> str:
    if not _IDENTIFIER.match(value):
        raise ValueError(f"invalid {what}: {value!r}")
    return value


def setup_statements(catalog: str) -> list[str]:
    """Idempotent DDL that must exist before the pipeline runs."""
    c = _check_identifier(catalog, "catalog")
    stmts = [
        f"CREATE SCHEMA IF NOT EXISTS `{c}`.`{name}` COMMENT '{comment}'"
        for name, comment in SCHEMAS.items()
    ]
    return stmts


def render_metric_view(yaml_text: str, catalog: str) -> str:
    c = _check_identifier(catalog, "catalog")
    body = yaml_text.replace("{{catalog}}", c)
    if "{{" in body:
        raise ValueError("unresolved placeholder in metric view YAML")
    return (
        f"CREATE OR REPLACE VIEW `{c}`.retail_semantic.retail_metrics\n"
        "WITH METRICS\nLANGUAGE YAML\nAS $$\n" + body.strip() + "\n$$"
    )


def grant_statements(catalog: str, analyst_group: str, engineer_group: str) -> list[str]:
    """Least privilege by layer.

    Analysts read only Gold and the semantic layer. Engineers can read every layer,
    including Silver (which still holds contact details) and the quarantine tables.
    Writes happen only through the pipeline's own identity, so nobody gets MODIFY.
    """
    c = _check_identifier(catalog, "catalog")
    analysts = f"`{analyst_group}`"
    engineers = f"`{engineer_group}`"
    stmts = [
        f"GRANT USE CATALOG ON CATALOG `{c}` TO {analysts}",
        f"GRANT USE CATALOG ON CATALOG `{c}` TO {engineers}",
    ]
    for schema in ("retail_gold", "retail_semantic"):
        stmts.append(f"GRANT USE SCHEMA, SELECT ON SCHEMA `{c}`.`{schema}` TO {analysts}")
    for schema in SCHEMAS:
        stmts.append(f"GRANT USE SCHEMA, SELECT ON SCHEMA `{c}`.`{schema}` TO {engineers}")
    return stmts
