# Design decisions

Each entry gives the situation, what I chose, and what I gave up. They are in the order the data flows.

## 1. Read CDC sources in batch, append-only sources as a stream

Lakeflow Connect writes the Salesforce and Postgres Bronze tables with `MERGE`. A streaming read only accepts appends, so it stops on the first update (v1 hit this with `DELTA_SOURCE_TABLE_IGNORE_CHANGES`). The CSV transactions are the opposite: files only ever add rows.

Decision: the four Lakeflow Connect sources become materialized views in Silver. Transactions are a streaming table that processes only new rows.

Given up: a materialized view may recompute in full on each update. At this data size that takes seconds. At much larger sizes I would look at reading the Bronze change feed instead.

## 2. Keep Bronze transactions as strings

Type inference on CSV guesses from a sample. A later file with "N/A" in a numeric column then either fails the stream or gets rescued into a JSON column nobody reads.

Decision: Auto Loader loads every column as a string (`inferColumnTypes = false`). Silver casts with `try_cast` and `try_to_timestamp`, which return NULL instead of failing under ANSI mode, and the NULL then fails a quality rule.

Given up: Bronze is less convenient to query by hand. It is not meant for querying.

## 3. Two severities of quality rule, and a quarantine table

`expect_or_drop` on its own only records how many rows it dropped. When a number looks wrong, the first question is which rows were dropped and why.

Decision: hard rules drop the row from Silver and write it to `retail_quality.quarantine` with the rule names. Warning rules keep the row and count the failure. Silver and quarantine share the shaping function and the rules, and a reconciliation check proves that every Bronze transaction ends up in one of the two.

The line between the two kinds: if the row would make a number wrong (negative quantity, discount bigger than the sale), it is hard. If it only makes a breakdown less complete (missing product ID, unknown payment mode), it is a warning, and the row goes to the unknown member in Gold.

## 4. Revenue is the transaction line's net amount

v1 summed the Salesforce opportunity `amount` from `fact_sales`. An opportunity linked to ten transactions was counted ten times, and the dashboard and metric view used two different formulas.

Decision: revenue is `quantity * selling_price - discount_amount` per transaction line, defined once in the metric view. The dashboard uses the same expressions and a test fails if they diverge. The opportunity amount is not in `fact_sales`, because it belongs to a different grain.

## 5. Join opportunities through a unique-name bridge

The POS export carries the opportunity name, not the Salesforce ID, and Salesforce does not enforce unique names. A plain name join duplicates a sale once per matching opportunity.

Decision: build a lookup of normalised names that match exactly one live opportunity and join only through it. Ambiguous names are reported by `dq_checks` as a warning.

Given up: sales with an ambiguous name get no customer. That is visible in the warning count, and the real fix is to add the opportunity ID to the export.

## 6. SCD Type 2 dimensions with point-in-time joins

v1 captured SCD2 history for products and accounts in Bronze, then kept only the current row in Silver, so the history was never used.

Decision: Silver keeps every version and Gold builds SCD2 dimensions with `valid_from` / `valid_to`. The fact joins on `valid_from <= transaction_timestamp < valid_to`. The earliest version of each key is treated as valid from 1900-01-01, because history only starts on the day ingestion was switched on and older sales would otherwise match nothing.

Given up: a product's first recorded attributes are assumed to have applied before ingestion began. That is the usual convention and the alternative is losing those sales from every product breakdown.

## 7. Hash surrogate keys and an unknown member

Gold tables are materialized views, which can be recomputed from scratch. An identity column would renumber on every full recompute and break the fact's foreign keys.

Decision: `product_sk = xxhash64(product_id, valid_from)`, and the same for customers. Each dimension has a `-1` unknown row, and unmatched facts point to it. Joins from the metric view are therefore always inner-safe, and revenue never disappears from a breakdown because of a missing dimension row.

Given up: a 64-bit hash can in theory collide. `dq_checks` fails the pipeline if a key is ever duplicated.

## 8. De-duplicate in two places

The same CSV can be uploaded twice under different names.

Decision: Silver drops repeated `transaction_id`s within a 7-day watermark, which keeps streaming state bounded. `fact_sales` keeps the latest copy of each ID as a backstop for later re-uploads, and `dq_checks` fails the pipeline if the grain is still broken.

## 9. No direct PII in Gold

Analysts need city, state, industry and segment. They do not need phone numbers or street addresses.

Decision: contact details stay in Silver, and grants give analysts Gold and the semantic layer only. Leaving the columns out is simpler to reason about than column masks on every consumer table.

## 10. One bundle, two targets, dev reads production Bronze

Decision: dev writes to `retail_s_dev` and reads the Salesforce and Postgres Bronze tables from `retail_s` read-only. A dev run then uses real source data without its own Lakeflow Connect connections and cannot write to production.

Given up: dev and prod share the ingestion pipelines. They are incremental and idempotent, so running them from a dev job only loads what is new.

## 11. Business logic in a package, pipelines as thin wiring

Pipeline files only run inside Databricks, so logic written directly in them can only be tested by deploying.

Decision: every transformation is a function in `src/retailq` that takes and returns a DataFrame, tested with a local SparkSession. The pipeline files read inputs and call those functions. The pipeline's `root_path` puts `src/` on `sys.path` at run time so the imports work, and a static test checks that every import in a pipeline file resolves.

## 12. Job settings

- Ingestion of the two sources runs in parallel because neither depends on the other.
- The file-arrival trigger waits for 2 minutes without new files and fires at most every 5 minutes, so one batch of files gives one run.
- Serverless performance target is `STANDARD`, the cheaper mode. The job has no seconds-level SLA.
- Deploys are manual (`workflow_dispatch`). A push to `main` runs CI but never deploys by itself.
