"""Every table name in one place, built from the pipeline configuration.

`catalog` is where this pipeline writes (retail_s_dev in dev, retail_s in prod).
`source_catalog` is where the Lakeflow Connect ingestion pipelines write the
Salesforce and Postgres Bronze tables. Dev reads those read-only, so a dev run never
needs its own copy of the source systems.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Tables:
    catalog: str
    source_catalog: str

    @classmethod
    def from_spark(cls, spark) -> "Tables":
        return cls(
            catalog=spark.conf.get("retailq.catalog"),
            source_catalog=spark.conf.get("retailq.source_catalog"),
        )

    # Written by Lakeflow Connect, outside this pipeline.
    @property
    def sf_account(self) -> str:
        return f"{self.source_catalog}.salesforce_bronze.account"

    @property
    def sf_opportunity(self) -> str:
        return f"{self.source_catalog}.salesforce_bronze.opportunity"

    @property
    def pg_product_catalog(self) -> str:
        return f"{self.source_catalog}.postgres_bronze.product_catalog"

    @property
    def pg_inventory(self) -> str:
        return f"{self.source_catalog}.postgres_bronze.inventory"

    # Owned by this pipeline.
    def bronze(self, name: str) -> str:
        return f"{self.catalog}.blob_bronze.{name}"

    def silver(self, name: str) -> str:
        return f"{self.catalog}.retail_silver.{name}"

    def quality(self, name: str) -> str:
        return f"{self.catalog}.retail_quality.{name}"

    def gold(self, name: str) -> str:
        return f"{self.catalog}.retail_gold.{name}"
