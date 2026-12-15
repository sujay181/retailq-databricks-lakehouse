# Databricks notebook source
# MAGIC %md
# MAGIC # Set up schemas
# MAGIC
# MAGIC Idempotent: creates the schemas the pipeline writes to if they do not exist yet.
# MAGIC The catalog itself must already exist (creating catalogs needs metastore-level rights).

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(".."))  # make src/ importable for retailq

from retailq.deploy import setup_statements  # noqa: E402

dbutils.widgets.text("catalog", "retail_s_dev")
catalog = dbutils.widgets.get("catalog")

for statement in setup_statements(catalog):
    print(statement)
    spark.sql(statement)
