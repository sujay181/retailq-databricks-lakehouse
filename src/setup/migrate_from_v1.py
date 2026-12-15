# Databricks notebook source
# MAGIC %md
# MAGIC # One-time migration from the UI-built version (v1)
# MAGIC
# MAGIC Run this **once, by hand**, before the first `databricks bundle deploy -t prod`.
# MAGIC It is not part of the job.
# MAGIC
# MAGIC v1 created some objects outside any pipeline (views from `Gold_views.sql`, the
# MAGIC calendar table, the Auto Loader notebook's Bronze table). A pipeline cannot take
# MAGIC over a table it did not create, so these have to go before the bundle's pipeline
# MAGIC can create its own tables under the same names.
# MAGIC
# MAGIC Before running:
# MAGIC 1. Delete the old Silver/Gold pipeline (`7e65cffa-...`) in the UI. In Unity Catalog,
# MAGIC    deleting a pipeline also drops the tables it owned (`retail_silver.*`,
# MAGIC    `retail_gold.fact_sales`).
# MAGIC 2. Leave the two Lakeflow Connect ingestion pipelines alone: the bundle reuses them.
# MAGIC
# MAGIC Nothing is lost for good: the transaction CSVs stay in the volume and the pipeline
# MAGIC reloads them all on its first run; Salesforce and Postgres Bronze are untouched.
# MAGIC
# MAGIC `dry_run` defaults to `true` and only prints what would happen.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_s")
dbutils.widgets.text("landing_path", "/Volumes/retail_s/volume/blob_source/transaction_source/")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"])

catalog = dbutils.widgets.get("catalog")
landing_path = dbutils.widgets.get("landing_path").rstrip("/")
dry_run = dbutils.widgets.get("dry_run") == "true"

# Objects v1 created outside a pipeline.
V1_OBJECTS = [
    f"{catalog}.blob_bronze.transactions",
    f"{catalog}.retail_gold.dim_customer",
    f"{catalog}.retail_gold.dim_product",
    f"{catalog}.retail_gold.fact_inventory",
    f"{catalog}.retail_gold.dim_calendar",
    f"{catalog}.retail_gold.calendar",
]
# Auto Loader state the v1 notebook kept inside the landing folder.
V1_AUTOLOADER_DIRS = [f"{landing_path}/_schema", f"{landing_path}/_checkpoints"]

# COMMAND ----------

DROP_BY_TYPE = {
    "VIEW": "DROP VIEW",
    "MANAGED": "DROP TABLE",
    "EXTERNAL": "DROP TABLE",
    "MATERIALIZED_VIEW": "DROP MATERIALIZED VIEW",
    "STREAMING_TABLE": "DROP TABLE",
}

for name in V1_OBJECTS:
    if not spark.catalog.tableExists(name):
        print(f"skip   {name} (does not exist)")
        continue
    table_type = spark.catalog.getTable(name).tableType
    statement = f"{DROP_BY_TYPE.get(table_type, 'DROP TABLE')} IF EXISTS {name}"
    print(f"{'would' if dry_run else 'run  '} {statement}   [{table_type}]")
    if not dry_run:
        spark.sql(statement)

for path in V1_AUTOLOADER_DIRS:
    print(f"{'would' if dry_run else 'run  '} remove {path}")
    if not dry_run:
        dbutils.fs.rm(path, True)

print("\nDry run only. Set dry_run = false to apply." if dry_run else "\nDone.")
