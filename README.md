# RetailQ: retail analytics lakehouse on Databricks

RetailQ brings retail data from three kinds of source (a PostgreSQL database, Salesforce CRM and CSV files dropped into cloud storage) into Databricks. It cleans the data through a Bronze, Silver and Gold medallion design, defines the business KPIs once in a metric view, and serves them through an AI/BI dashboard and a Genie space. One Databricks job runs the whole flow when a new file arrives.

Everything that runs in the workspace is defined in this repository as a Databricks Asset Bundle, so the same code deploys to a dev and a prod catalog. The transformation logic lives in a Python package with 73 unit tests that run in CI on every push.

Built on Databricks Free Edition (serverless) with Unity Catalog.

![Retail sales dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    PG[(PostgreSQL<br/>Neon)] -->|Lakeflow Connect| B
    SF[(Salesforce<br/>CRM)] -->|Lakeflow Connect| B
    CSV[/CSV files in<br/>UC volume/] -->|Auto Loader| B
    B[Bronze<br/>raw, SCD1 / SCD2] -->|typing + quality rules| S[Silver<br/>cleaned, typed]
    B -.->|rows that fail| Q[(Quarantine)]
    S --> G[Gold<br/>star schema]
    G --> C{DQ checks}
    C -->|pass| M[Metric view]
    M --> D[AI/BI dashboard]
    M --> GS[Genie space]
```

| Layer | Schema | What happens there |
|---|---|---|
| Bronze | `postgres_bronze`, `salesforce_bronze`, `blob_bronze` | Raw copies of each source, loaded incrementally. CSV columns stay as strings. |
| Silver | `retail_silver` | Snake-case columns, types, derived fields, row-level quality rules, de-duplication |
| Quality | `retail_quality` | `quarantine` (rejected rows with reasons) and `dq_checks` (table-level checks) |
| Gold | `retail_gold` | Star schema: `fact_sales`, `fact_inventory`, SCD2 `dim_product` and `dim_customer`, `dim_calendar` |
| Semantic | `retail_semantic` | `retail_metrics` metric view: the single definition of every KPI |

## Data model

```mermaid
erDiagram
    fact_sales }o--|| dim_product : product_sk
    fact_sales }o--|| dim_customer : customer_sk
    fact_sales }o--|| dim_calendar : transaction_date
    fact_inventory }o--|| dim_product : product_sk

    fact_sales {
        string transaction_id PK "grain: one row per transaction"
        timestamp transaction_timestamp
        date transaction_date FK
        bigint product_sk FK
        bigint customer_sk FK
        int quantity
        decimal selling_price
        decimal gross_amount "quantity * selling_price"
        decimal discount_amount
        decimal net_amount "gross - discount = revenue"
    }
    dim_product {
        bigint product_sk PK "hash(product_id, valid_from)"
        string product_id
        string category
        decimal unit_price
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_customer {
        bigint customer_sk PK "hash(customer_id, valid_from)"
        string customer_id
        string customer_name
        string industry
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_calendar {
        date date PK
        int date_key
        int year
        string year_month
        string day_of_week_name
    }
```

The grain of `fact_sales` is one row per `transaction_id`, and the pipeline fails if that ever stops being true. Product and customer keys point at the dimension version that was valid when the sale happened, so a sale from March reports the category the product had in March. A fact row whose product or customer cannot be matched points at the unknown member (`-1`) and still counts towards revenue.

## Data sources and ingestion

| Source | Table | Method | History in Bronze |
|---|---|---|---|
| PostgreSQL (Neon) | `product_catalog` | Lakeflow Connect, timestamp cursor | SCD Type 2 |
| PostgreSQL (Neon) | `inventory` | Lakeflow Connect, timestamp cursor | SCD Type 1 |
| Salesforce | `account` | Lakeflow Connect | SCD Type 2 |
| Salesforce | `opportunity` | Lakeflow Connect | SCD Type 1 |
| CSV in a UC volume | `transactions` | Auto Loader inside the pipeline | Append-only |

The two Lakeflow Connect pipelines were set up in the UI. The bundle refers to them by ID and runs them as job tasks. `databricks bundle generate pipeline --existing-pipeline-id <id>` exports either one to YAML when it is time to bring them into the bundle as well.

Auto Loader runs inside the declarative pipeline, so Databricks manages its schema and checkpoint locations. Every CSV column lands as a string, plus the source file path and ingestion time. A malformed value in a file can therefore never stop ingestion; types are enforced in Silver.

## Repository layout

```
databricks.yml                  bundle: variables and the dev / prod targets
resources/                      pipeline, job and dashboard definitions
src/
  retailq/                      transformation library (all business logic, unit-tested)
    cleaning.py                 trimming, safe casts, key normalisation
    silver.py                   Bronze -> Silver shaping for each source
    quality.py                  every quality rule, quarantine split
    scd.py                      SCD2 validity, surrogate keys, point-in-time joins
    gold.py                     dimensions, facts, opportunity bridge, calendar
    checks.py                   table-level checks (grain, reconciliation, freshness)
    deploy.py                   SQL for schema setup, metric view and grants
    tables.py                   every table name, built from pipeline config
  pipelines/                    Lakeflow declarative pipeline sources (thin wiring only)
    bronze/ silver/ gold/ quality/
  semantic/                     metric_view.yaml + the notebook that deploys it
  setup/                        schema setup, grants, one-time v1 migration
tests/                          pytest suite, local SparkSession
dashboard/                      AI/BI dashboard (.lvdash.json)
docs/decisions.md               design decisions and the alternatives considered
.github/workflows/              CI (lint, format, tests, bundle validate) and manual deploy
```

The pipeline files hold no logic of their own. Each one reads its inputs and calls a function from `retailq`, which is what makes the logic testable without a workspace.

## Data quality

Each source has two kinds of row-level rule, kept together in `src/retailq/quality.py`:

| Kind | Meaning | What happens to the row | Examples |
|---|---|---|---|
| Hard | The row is wrong or unusable | Dropped from Silver, written to `retail_quality.quarantine` with the names of the rules it broke | no transaction ID, quantity <= 0, price that could not be parsed, discount larger than the line amount, negative stock |
| Warning | The row is usable but incomplete | Kept in Silver; the failure is counted in the pipeline event log | unknown payment mode, missing supplier, unknown opportunity stage |

The Silver tables and the quarantine table are built from the same shaping function and the same rules, so together they account for every Bronze row. Rules are written to be NULL-safe, which a unit test checks for every rule.

Some problems only show at table level, so `retail_quality.dq_checks` runs these after Gold is built:

| Check | Severity | What it catches |
|---|---|---|
| `fact_sales_grain` | critical | duplicate or NULL `transaction_id` in the fact table |
| `dim_product_key_unique`, `dim_customer_key_unique` | critical | duplicate surrogate keys |
| `transactions_reconciled` | critical | a Bronze transaction that is in neither Silver nor quarantine (silent data loss) |
| `fact_sales_unknown_product`, `fact_sales_unknown_customer` | warning | sales that could not be linked to a product or customer |
| `ambiguous_opportunity_names` | warning | opportunity names shared by more than one live opportunity |
| `transactions_freshness` | warning | no new transactions in the last 30 days |

A failed critical check fails the pipeline update with `expect_or_fail`, so the job stops before the metric view and dashboard refresh and nobody sees wrong numbers.

## Gold and semantic layer

Revenue is `quantity * selling_price - discount_amount`, summed at transaction grain. It is defined once in `src/semantic/metric_view.yaml`; the dashboard uses the same expressions, and `tests/test_semantic.py` fails CI if the two drift apart.

The transactions file only carries the opportunity *name*, not its Salesforce ID. Names are not unique in Salesforce, so `fact_sales` joins through a bridge that keeps only names matching exactly one live opportunity. Ambiguous names are reported by `dq_checks` instead of being guessed.

The metric view defines 8 measures (transaction count, total revenue, gross sales, total discount, discount rate, quantity, average transaction value, unique customers) and 18 dimensions across date, product, store, channel and customer, with synonyms for Genie.

## Orchestration

`resources/retailq_end_to_end.job.yml` defines the job:

```mermaid
flowchart LR
    A[setup_schemas] --> D
    B[ingest_salesforce] --> D
    C[ingest_postgres] --> D
    D[lakehouse_pipeline<br/>Bronze, Silver, Gold, DQ] --> E[deploy_semantic_layer]
    E --> F[apply_grants]
    E --> G[refresh_dashboard]
```

- It starts on file arrival in the landing volume, waiting until no new file has arrived for 2 minutes and at most once every 5 minutes, so a batch of files dropped together gives one run.
- The two source systems load in parallel; each ingestion task retries twice.
- One run at a time, with queuing. Failure and long-run (over 1 hour) alerts go by email.
- Serverless performance target is `STANDARD`. This is a batch job without a seconds-level SLA, so it takes the cheaper mode and accepts a slower start.

## Environments and deployment

| Target | Writes to | Reads Salesforce / Postgres Bronze from | Trigger |
|---|---|---|---|
| `dev` (default) | `retail_s_dev` | `retail_s` (read-only) | paused (development mode) |
| `prod` | `retail_s` | `retail_s` | file arrival |

Dev reads the production Bronze tables read-only, so a dev run needs no copy of the source systems and never writes to production.

```bash
databricks bundle validate -t dev
```

```bash
databricks bundle deploy -t dev
```

```bash
databricks bundle run retailq_end_to_end -t dev
```

The dev catalog has to exist first (`CREATE CATALOG retail_s_dev`); the job's first task creates the schemas.

CI (`.github/workflows/ci.yml`) runs ruff, a format check and the test suite on every push and pull request, then `databricks bundle validate` for both targets when the `DATABRICKS_HOST` and `DATABRICKS_TOKEN` secrets are set. Deploys run from `.github/workflows/deploy.yml`, started by hand with a choice of target.

## Testing

```bash
pip install -r requirements-dev.txt
```

```bash
pytest
```

The tests use a local SparkSession with ANSI mode on, the same as serverless. They cover:

- typing and amount calculation, including the cases that used to break (decimal prices, unparseable values, blank discounts)
- that every rule is NULL-safe and that Silver plus quarantine equals Bronze
- point-in-time joins: a sale before the first dimension version, on a version boundary, and after a change
- the fact grain with a re-uploaded file and an ambiguous opportunity name in the input
- the metric view and dashboard: every column they reference exists in Gold, and both define revenue the same way
- the bundle: every variable is declared, every path exists, every `retailq` import in a pipeline file resolves

## Governance

- Gold carries no direct PII. Phone numbers and street addresses stay in Silver because no report needs them.
- `src/setup/apply_grants.py` grants by layer: analysts get `SELECT` on Gold and the semantic layer only, engineers can read every layer, and nobody gets `MODIFY` because only the pipeline writes. It runs when `apply_grants` is `true`, since the groups have to exist first.
- Every table has a comment that states its grain or purpose, and a `quality` table property (`bronze`, `silver`, `gold`, `quarantine`).

## Migrating from v1

v1 was built in the UI. To move the existing `retail_s` catalog onto the bundle:

1. Deploy and run the `dev` target and compare the numbers.
2. Delete the old Silver/Gold pipeline in the UI. In Unity Catalog this also drops the tables it owned.
3. Run `src/setup/migrate_from_v1.py` with `dry_run = true`, check the list, then run it with `false`. It drops the views and tables v1 created outside a pipeline and clears the old Auto Loader state from the landing folder.
4. Optionally bind the existing dashboard so its URL is kept: `databricks bundle deployment bind retail_sales <dashboard-id> -t prod`.
5. `databricks bundle deploy -t prod`, then run the job. Auto Loader reloads every CSV still in the volume.

## Lesson learned: streaming tables vs CDC sources

The first end-to-end run of v1 failed in Silver with `DELTA_SOURCE_TABLE_IGNORE_CHANGES`.

The Silver `account` table was a streaming table (`spark.readStream`). A streaming read expects an append-only source, but Lakeflow Connect maintains the Bronze table with `MERGE`. When the SCD Type 2 update rewrote existing rows, the stream stopped instead of guessing how to apply the change.

I changed the dataset to a materialized view (`spark.read`), which recomputes from the current state of Bronze and handles updates and deletes. v2 applies the same rule everywhere: all four Lakeflow Connect sources are read as materialized views, and the one append-only source, transactions, is read as a stream. See `docs/decisions.md`.

## Known limitations and next steps

- The Lakeflow Connect pipelines are still configured in the UI, not in the bundle.
- The dashboard defines its own measures (kept equal to the metric view by a test). Querying the metric view directly would remove the duplication.
- `fact_sales` carries opportunity links but not opportunity amounts. Pipeline analysis would need a separate `fact_opportunity` at opportunity grain.
- Quarantined rows are kept for inspection, but there is no replay step yet. Fixed rows currently come back by correcting the source and reloading.
- At larger volumes the quarantine view, which re-reads all Bronze transactions, should become a streaming table fed by append flows.
