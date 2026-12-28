# Instacart PySpark and Delta Lake Pipeline

A bronze, silver, and gold pipeline on Databricks over the Instacart Market Basket dataset. It loads orders incrementally by month with MERGE, runs data quality checks that stop bad runs, and runs as a scheduled Databricks Workflow.

## Architecture

```
CSV files (Unity Catalog volume, raw schema)
        |
        v
01_bronze          raw tables, explicit schemas, metadata columns
        |
        v
02_silver_orders   typed, deduplicated, MERGE by month; bad rows quarantined
03_silver_items    joined to products; orphan items quarantined
        |
        v
04_gold            daily orders, department reorder rate, top products
        |
        v
05_dq_checks       8 checks, results saved, critical failures stop the job
```

Each layer has a single job:

- **Bronze** keeps the source as it arrived, so any later step can be rerun from it.
- **Silver** is clean and typed. Rows that fail a rule are kept in a quarantine table with the reason, not deleted.
- **Gold** holds the tables people analyze.

## Data

- Source: Instacart Market Basket Analysis (Kaggle). Download the CSVs and upload them to a Unity Catalog volume at `/Volumes/pyspark_project/raw/instacart/`.
- Files used:
  - `orders.csv`: order_id, user_id, timestamp
  - `all_order_products.csv`: order_id, product_id, add_to_cart_order
  - `products.csv`: product_id, product_name, aisle_id, department_id

## Assumptions and limitations

- **No prices.** The dataset has no price data, so gold tables use counts, not revenue.
- **Derived reorder flag.** The dataset has no `reordered` column. An item counts as a reorder if the same user bought the same product in an earlier order. This may not match Instacart's original flag.
- **No department or aisle names.** This copy of the dataset has only IDs, so department tables use `department_id`.
- **Historical data.** The data covers a fixed period and does not receive new orders. A scheduled run loads the month given by `run_date`. In a live system, the same parameter would select each day's new data.
- **Check order.** Data quality checks run after the gold tables are rebuilt. A critical failure fails the job, but gold has already been updated by that point. See "Possible improvements."
- **Initial load.** `silver.orders` already held all 3,346,083 orders from an earlier build, so the MERGE runs in this project updated existing rows and inserted none. The reruns show idempotency; they do not show a first load of each month from an empty table.

## How it works

| Task | Notebook | What it does | Rerun safe because |
|---|---|---|---|
| 1 | `01_bronze` | Loads the three CSVs into bronze Delta tables, adds `ingested_at` and `source_file` | Overwrites the tables |
| 2 | `02_silver_orders` | Casts types, parses timestamps, quarantines bad rows, MERGEs the `run_date` month into `silver.orders` | MERGE on `order_id` updates existing rows instead of adding duplicates |
| 3 | `03_silver_items` | Removes duplicate (order_id, product_id) pairs, quarantines orphan items, joins product details | Overwrites the tables, with row accounting |
| 4 | `04_gold` | Builds `daily_orders`, `department_summary`, `top_products_by_department` | Overwrites the tables |
| 5 | `05_dq_checks` | Runs 8 checks, appends results to `gold.dq_results`, fails the job on a critical failure | Results are appended with a timestamp, so history is kept |

### Data quality checks

| Check | Severity | What it tests |
|---|---|---|
| orders_not_empty | critical | Orders table has rows |
| orders_order_id_not_null | critical | Every order has a key |
| orders_order_id_unique | critical | No duplicate order keys |
| orders_user_id_not_null | warning | Every order has a user |
| items_no_orphans | critical | Every item belongs to a real order |
| items_product_known | warning | Every item has a product name |
| daily_matches_orders | critical | Gold daily totals equal silver order count |
| reorder_rate_in_range | critical | Department reorder rates are between 0 and 1 |

The failure test added one duplicate row to `silver.orders`. `orders_order_id_unique` failed with 1 failed row, and task 05 stopped the job with `ValueError: Critical data quality checks failed: ['orders_order_id_unique']`. The other seven checks passed, including `daily_matches_orders`, so the reconciliation check did not catch this duplicate. Task 05 is the last task, so no downstream task was affected, but gold had already been rebuilt before the checks ran.

## How to run

1. Download the Instacart CSVs from Kaggle.
2. Create a catalog `pyspark_project` (or use the `workspace` catalog with a schema prefix) and a volume `raw.instacart`. Upload the CSVs to it.
3. Import the notebooks from `notebooks/` into a folder in your Databricks workspace named `instacart_pipeline`.
4. Create a Workflow job with the five tasks in the order shown above. Set the task dependencies, 2 retries per task, and a failure email.
5. Add a job parameter named `run_date`, for example `2018-05-01`.
6. Run the job. To test incremental loading, run again with `2018-06-01`, then rerun `2018-06-01` and confirm the order count does not change.

## Results

Measured on Databricks Free Edition with serverless compute, December 27 and 28, 2026. Durations come from the Workflow run list. Updated and inserted counts come from `DESCRIBE HISTORY` on `silver.orders` and row counts by table version. "Updated" is the number of matched rows the MERGE rewrote, which is the batch size for that month.

| Run | run_date | Total duration | Orders updated (matched) | New orders (inserted) | DQ result |
|---|---|---|---|---|---|
| 1 | 2018-05-01 | 2m 8s | 318,965 | 0 | 8 of 8 PASS |
| 2 | 2018-06-01 | 3m 9s | 268,559 | 0 | 8 of 8 PASS |
| 3 (rerun of 2018-06-01) | 2018-06-01 | 1m 34s | 268,559 | 0 | 8 of 8 PASS |
| 4 (failure test) | 2018-06-01 | 5m 43s, cancelled during retries | not checked | not checked | 7 of 8 PASS; `orders_order_id_unique` FAIL (1 row) |
| 5 (clean rebuild after restore) | 2018-05-01 | 1m 43s | not checked | not checked | 8 of 8 PASS |

Run 4 was cancelled by hand after its retries failed the same way. Its duration includes the retry wait, so it is not comparable to the other runs. Before the test, `silver.orders` was restored to the version prior to the injected duplicate, and the table was confirmed at 3,346,083 rows with all order IDs distinct. Run 5 rebuilt gold from that restored table.

Row counts from the bronze, silver, and gold layers:

| Table | Rows |
|---|---|
| bronze.orders | 3,346,083 |
| bronze.order_products | 33,819,106 |
| bronze.products | 49,688 |
| silver.orders | 3,346,083 |
| silver.order_items | 33,819,106 |
| silver.orders_quarantine | 0 |
| silver.order_items_quarantine | 0 |
| gold.daily_orders | 372 |
| gold.department_summary | 22 |
| gold.top_products_by_department | 106 |

Row accounting holds: bronze orders equal silver orders plus quarantine (3,346,083 = 3,346,083 + 0), and bronze order products equal silver order items plus quarantine (33,819,106 = 33,819,106 + 0).

## Design decisions

- **MERGE for orders, overwrite for everything else.** Orders accumulate over time, so a merge loads only the new month. Items and gold are cheap to rebuild from silver, so overwriting them keeps the logic simple.
- **Quarantine instead of deletion.** Rejected rows are kept with a reason, and row counts are checked so nothing disappears silently.
- **Deduplicate before MERGE.** Delta rejects a merge when two source rows match the same target row.
- **Critical and warning severities.** Only problems that would make reports wrong stop the job.
- **Results appended to `dq_results`.** This keeps the history of every check run, so you can see when a problem started.
- **Delta history for rollback.** `DESCRIBE HISTORY` and time travel cover rollback and audit within the retention period. Row-level history of changes would need a snapshot table, which this project does not build.

## Possible improvements

- Run the data quality checks before the gold tasks, so a critical failure keeps gold unchanged. This needs the gold checks to read the previous gold tables, or the checks to be split into silver and gold groups.
- Add a reconciliation check that counts distinct order IDs, so a duplicate is caught by the gold check as well as the uniqueness check.
- Add pytest tests for the cleaning logic, with one good row and one bad row.
- Replace the fixed `run_date` with a dynamic value so the schedule moves forward through the data.
- Add a table of row-level order history using a slowly changing dimension, the same idea as dbt snapshots.

## Repository layout

```
instacart_pipeline/
├── README.md
├── .gitignore
├── notebooks/
│   ├── 01_bronze.py
│   ├── 02_silver_orders.py
│   ├── 03_silver_items.py
│   ├── 04_gold.py
│   └── 05_dq_checks.py
└── docs/
    └── architecture.md
```