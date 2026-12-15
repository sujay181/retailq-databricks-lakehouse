"""Bronze: POS transaction CSVs from the landing volume, loaded with Auto Loader.

Inside the pipeline Auto Loader's schema and checkpoint locations are managed for us,
so nothing is written into the landing folder that the job's file-arrival trigger watches.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from retailq.tables import Tables

T = Tables.from_spark(spark)
LANDING_PATH = spark.conf.get("retailq.landing_path")


@dp.table(
    name=T.bronze("transactions"),
    comment=(
        "Raw POS transactions: one row per CSV line, every column kept as STRING, "
        "plus source file and ingestion time for lineage."
    ),
    table_properties={"quality": "bronze"},
)
def bronze_transactions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        # All columns land as STRING, so a malformed value can never stop ingestion.
        # Types are enforced in Silver, where rows that fail go to quarantine.
        .option("cloudFiles.inferColumnTypes", "false")
        # A new column in the CSV is added to the table instead of being dropped.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(LANDING_PATH)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
