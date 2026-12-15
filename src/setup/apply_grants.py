# Databricks notebook source
# MAGIC %md
# MAGIC # Apply Unity Catalog grants
# MAGIC
# MAGIC Least privilege by layer: analysts read Gold and the semantic layer only; engineers
# MAGIC read every layer. Skipped unless `apply_grants` is `true`, because the groups have to
# MAGIC exist in the workspace first.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(".."))  # make src/ importable for retailq

from retailq.deploy import grant_statements  # noqa: E402

dbutils.widgets.text("catalog", "retail_s_dev")
dbutils.widgets.text("apply_grants", "false")
dbutils.widgets.text("analyst_group", "retail_analysts")
dbutils.widgets.text("engineer_group", "retail_data_engineers")

if dbutils.widgets.get("apply_grants").lower() != "true":
    dbutils.notebook.exit("apply_grants is false: no grants applied")

for statement in grant_statements(
    dbutils.widgets.get("catalog"),
    dbutils.widgets.get("analyst_group"),
    dbutils.widgets.get("engineer_group"),
):
    print(statement)
    spark.sql(statement)
