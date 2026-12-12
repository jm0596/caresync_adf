%md
# CareSync Health Network - Azure Data Factory Repository

> Part of **CareSync Health Network - Metadata-Driven Data Platform on Azure & Databricks**.
> This repo is the **ingestion and orchestration layer** built in Azure Data Factory (ADF). The companion **Databricks repo** (`caresync_adb`) holds the Landing to Bronze, Bronze to Silver and Gold transformation notebooks.

CareSync is an end-to-end, metadata-driven data engineering project for a multi-hospital healthcare network. It ingests relational data from an internal hospital system (PostgreSQL) and file feeds from external partners (CSV in ADLS Gen2), then moves the data through a **Bronze - Silver - Gold medallion architecture** on Databricks.

All ingestion runs from **one set of generic, parameterised pipelines** that read their configuration from a SQL control table. To onboard a new source you **add a row to `ctrl.table_config`**; you do not build a new pipeline. Each run is written to an audit table, and a status email is sent through **Azure Logic Apps**.

---

## Table of Contents

1. [Architecture](#architecture)
2. [Key Features](#key-features)
3. [Repository Structure](#repository-structure)
4. [Overall Project Structure](#overall-project-structure)
5. [Source Systems](#source-systems)
6. [Control Tables (ctrl schema)](#control-tables-ctrl-schema)
7. [Pipelines](#pipelines)
8. [Load Strategies](#load-strategies)
9. [Landing Zone Contract](#landing-zone-contract)
10. [Databricks Integration](#databricks-integration)
11. [Auditing & Email Alerts](#auditing--email-alerts)
12. [Linked Services & Datasets](#linked-services--datasets)
13. [Global Parameters](#global-parameters)
14. [Security](#security)
15. [CI/CD](#cicd)
16. [Onboarding a New Source](#onboarding-a-new-source)
17. [How to Run](#how-to-run)
18. [Troubleshooting](#troubleshooting)
19. [Tech Stack](#tech-stack)

---

## Architecture

```
  SOURCES                    ADF ORCHESTRATION (this repo)                               DATABRICKS (companion repo)       CONSUMPTION
 +----------------+   +--------------------------------------------------------+   +-----------------------------+   +-----------------+
 | Neon           |   | PL_MASTER                                              |   | landing_to_bronze           |   | AI/BI Dashboard |
 | PostgreSQL     |-->|  |- PL_SOURCE_TO_SILVER_MAIN (neon_postgres) --+       |   | bronze_to_silver            |   | Genie Agent     |
 | hospitals,     |   |  |- PL_SOURCE_TO_SILVER_MAIN (adls_csv) -------+       |-->| gold/patient_360            |-->| Genie ONE       |
 | doctors,       |   |  |     '- ForEach table -> PL_SOURCE_TO_SILVER_INNER   |   | gold/hospital_daily_summary |   |                 |
 | patients       |   |  |          Copy -> Landing -> Bronze -> Silver        |   | gold/lab_test_trends        |   |                 |
 |                |   |  |- PL_SILVER_TO_GOLD_MAIN  (after both complete)      |   +-----------------------------+   +-----------------+
 | Partner CSV    |-->|  '- PL_SEND_EMAIL          (after gold completes)      |
 | (ADLS Gen2)    |   +--------------------------------------------------------+
 | insurance,     |          |                     |                    |
 | lab_results    |   Azure SQL Database      Azure Key Vault     Azure Logic Apps
 +----------------+   ctrl.table_config       (secrets)           (status email)
                      ctrl.watermark
                      ctrl.audit_log
```

| Layer | Components |
| --- | --- |
| Ingestion | Azure Data Factory with metadata-driven Copy activities |
| Storage | ADLS Gen2 (`source` container for partner files, `landing` container for raw batches) |
| Transformation | Azure Databricks (PySpark, Delta Lake, Unity Catalog) |
| Control & Audit | Azure SQL Database, `ctrl` schema |
| Secrets | Azure Key Vault |
| Notifications | Azure Logic Apps (HTTP trigger to email) |
| CI/CD | GitHub, collaboration branch `main`, publish branch `adf_publish` |

---

## Key Features

* **Metadata-driven:** one generic pipeline chain ingests every table, relational or file-based. Its behaviour is set by rows in `ctrl.table_config`.
* **Parallel processing:** Postgres and CSV sources run at the same time, and the tables within each source run in a parallel `ForEach`.
* **Full and incremental loads:** `FULL`, plus watermark-based incremental extraction for `APPEND` and `MERGE` loads.
* **Run-level auditing:** every table and stage writes `IN_PROGRESS`, `SUCCESS` or `FAILED` to `ctrl.audit_log`, with record counts, all under the master run ID.
* **Automated status email:** the subject is dynamic (environment, SUCCESS or FAILED, run ID) and the body includes a status table. The email is sent whether the run succeeds or fails.
* **No plain-text passwords:** every credential is a Key Vault secret reference.

---

## Repository Structure

```
caresync_adf/
|-- README.md
|-- pipeline/
|   |-- PL_MASTER.json                    <- entry point, orchestrates the whole run
|   |-- PL_SOURCE_TO_SILVER_MAIN.json     <- loops over active tables for one source system
|   |-- PL_SOURCE_TO_SILVER_INNER.json    <- processes one table: copy -> bronze -> silver -> watermark
|   |-- PL_SILVER_TO_GOLD_MAIN.json       <- runs the Gold notebooks
|   `-- PL_SEND_EMAIL.json                <- builds and sends the status email
|-- dataset/
|   |-- DS_ASQL_DB.json                   <- Azure SQL (ctrl tables, query-based)
|   |-- DS_POSTGRESQL.json                <- PostgreSQL source (query-based)
|   |-- DS_LANDING.json                   <- ADLS Parquet sink (container, folder parameters)
|   `-- DS_CSV_BINARY.json                <- ADLS Binary source/sink for CSV files (container, folder parameters)
|-- linkedService/
|   |-- AzureDataLakeStorage1.json
|   |-- AzureDatabricks1.json
|   |-- AzureKeyVault1.json
|   |-- AzureSqlDatabase1.json
|   `-- PostgreSql1.json
|-- factory/
|   `-- caresync-adb.json                 <- factory config, global parameters, system-assigned identity
`-- publish_config.json                   <- publish branch: adf_publish
```

---

## Overall Project Structure

| Folder | Contents |
| --- | --- |
| `01_Sources Data/` | Sample source data: Postgres DDL and seed data (`01_postgres/`), initial and incremental partner CSVs (`02_adls_csv/`) |
| `02_Metadata Table Queries/` | DDL and seed scripts for `ctrl.table_config`, `ctrl.watermark` and `ctrl.audit_log` |
| `03_Gold STTM/` | Source-to-target mapping used to design the Gold notebooks |
| `04_Azure Data Factory Repository/` | **This repo** |
| `05_Databricks_Repository/` | Databricks notebooks: landing_to_bronze, bronze_to_silver, calendar dimension, Gold notebooks |

---

## Source Systems

| Source | `source_system` | Entities | Extraction | Landing format |
| --- | --- | --- | --- | --- |
| Internal hospital system (Neon PostgreSQL) | `neon_postgres` | `hospitals`, `doctors`, `patients` | SQL query on `public.<source_table_name>` | Parquet (snappy) |
| External partner feeds (ADLS Gen2, `source` container) | `adls_csv` | `insurance_providers`, `lab_results` | Binary copy of files from `source_path` | CSV (copied as-is) |

---

## Control Tables (ctrl schema)

All three tables are in the Azure SQL Database. The DDL is in `02_Metadata Table Queries/`.

### `ctrl.table_config`: what to load and how

Columns the pipelines read:

| Column | Used by | Purpose |
| --- | --- | --- |
| `table_id` | All | Key passed between pipelines; joins to `watermark` and `audit_log` |
| `stage` | Gold | `SILVER_TO_GOLD` rows drive the Gold loop |
| `is_active` | Main, Gold | `1` = include in the run |
| `source_system` | Main, Inner | `neon_postgres` or `adls_csv`; picks the Switch branch and the landing folder |
| `source_table_name` | Inner | Postgres table name and landing subfolder |
| `source_path` | Inner | Folder in the `source` container for CSV feeds |
| `source_file_format` | Inner | Passed to `landing_to_bronze` |
| `bronze_table_name` | Inner | Passed as `table_name` to `landing_to_bronze` |
| `silver_table_name` | Inner | Passed as `table_name` to `bronze_to_silver` |
| `load_type` | Inner | `FULL`, `APPEND` or `MERGE` |
| `merge_keys` | Inner | Business keys for `MERGE` |
| `watermark_column` | Inner | Incremental filter column for Postgres |
| `gold_table_name` | Gold | Gold notebook name under `/gold/` |

### `ctrl.watermark`: incremental state

| Column | Purpose |
| --- | --- |
| `table_id` | Links to `table_config` |
| `watermark_value` | Last successful load time. Set to `SYSUTCDATETIME()` after Silver succeeds |

### `ctrl.audit_log`: one row per table per stage per run

| Column | Purpose |
| --- | --- |
| `adf_run_id` | Run ID of `PL_MASTER`, shared by all child pipelines |
| `table_id` | Table processed |
| `stage` | `SOURCE_TO_SILVER` or `SILVER_TO_GOLD` |
| `status` | `IN_PROGRESS`, then `SUCCESS` or `FAILED` |
| `start_time` / `end_time` | UTC timestamps |
| `records_written` | Value returned by the Databricks notebook (`runOutput`) |

---

## Pipelines

### 1. `PL_MASTER` (entry point)

| Step | Activity | Runs after |
| --- | --- | --- |
| 1a | Execute `PL_SOURCE_TO_SILVER_MAIN` (`source_system = neon_postgres`) | Start (in parallel with 1b) |
| 1b | Execute `PL_SOURCE_TO_SILVER_MAIN` (`source_system = adls_csv`) | Start (in parallel with 1a) |
| 2 | Execute `PL_SILVER_TO_GOLD_MAIN` | 1a **and** 1b *Completed* |
| 3 | Execute `PL_SEND_EMAIL` | 2 *Completed* |

`@pipeline().RunId` is passed down to every child as `adf_run_id`, so the whole run is tracked under a single ID. The *Completed* dependencies make sure Gold and the email still run when an earlier step fails.

### 2. `PL_SOURCE_TO_SILVER_MAIN`

Parameters: `source_system`, `adf_run_id`

1. **Lookup** `table_id` from `ctrl.table_config` where `is_active = 1` and `source_system` matches.
2. **ForEach** table (parallel):
   * **Script:** insert an `IN_PROGRESS` audit row (`stage = SOURCE_TO_SILVER`).
   * **Execute** `PL_SOURCE_TO_SILVER_INNER` with `table_id` and `adf_run_id`.
   * If it fails: **Script** sets the audit row to `FAILED`, then a **Fail** activity stops the pipeline ("Inner pipeline failed", code 500).

### 3. `PL_SOURCE_TO_SILVER_INNER` (per table)

Parameters: `table_id`, `adf_run_id`. Variables: `start_time`, `watermark_value`

1. **Lookup** the full config row for `table_id`. **Set** `start_time = formatDateTime(utcNow(), 'yyyy-MM-dd_hh:mm:ss')`. This value becomes the batch folder name.
2. **If** `load_type != FULL`: look up `ctrl.watermark` and store `watermark_value`.
3. **Switch** on `source_system`:
   * `neon_postgres`: **Copy** `SELECT * FROM public.<source_table_name>`, adding `WHERE <watermark_column> > '<watermark_value>'` for incremental loads. The sink is Parquet in `landing/<source_system>/<source_table_name>/<start_time>/`.
   * `adls_csv`: **Copy** binary files from `source/<source_path>` that were modified after `watermark_value`, to `landing/<source_system>/<source_table_name>/<start_time>/`.
4. **Databricks Notebook** `landing_to_bronze`
5. **Databricks Notebook** `bronze_to_silver`
6. **Script:** set the audit row to `SUCCESS` and record `records_written` from the `bronze_to_silver` output.
7. **If** `load_type != FULL`: **Script** sets `ctrl.watermark.watermark_value = SYSUTCDATETIME()`.

### 4. `PL_SILVER_TO_GOLD_MAIN`

Parameter: `adf_run_id`

1. **Lookup** `table_id` and `gold_table_name` from `ctrl.table_config` where `is_active = 1` and `stage = 'SILVER_TO_GOLD'`.
2. **ForEach** (parallel): insert an `IN_PROGRESS` audit row, then run the **Databricks Notebook** `/CareSync-repo/caresync_adb/gold/<gold_table_name>`.
   * On success, set the audit row to `SUCCESS` with `records_written`.
   * On failure, set it to `FAILED` and run a **Fail** activity ("Inner pipeline is failed", code 500).

### 5. `PL_SEND_EMAIL`

Parameter: `adf_run_id`

1. **Lookup** all `ctrl.audit_log` rows for the run, and **Lookup** the count of rows where `status != 'SUCCESS'`.
2. **Set** the subject: `<env> | SUCCESS|FAILED | CARESYNC MASTER RUN ID: <adf_run_id>`. It shows FAILED when the failed count is greater than 0.
3. **Set** the body header and footer, then build the Logic App JSON payload.
4. **Web activity** (POST) sends the payload to the Logic App URL.

---

## Load Strategies

| `load_type` | Postgres extraction | CSV extraction | Silver write (`bronze_to_silver`) | Watermark updated |
| --- | --- | --- | --- | --- |
| `FULL` | Entire table | All files in `source_path` | Overwrite | No |
| `APPEND` | Rows where `watermark_column > watermark_value` | Files modified after `watermark_value` | Insert | Yes |
| `MERGE` | Rows where `watermark_column > watermark_value` | Files modified after `watermark_value` | Upsert on `merge_keys` | Yes |

---

## Landing Zone Contract

ADF writes each batch to the `landing` container:

```
landing/<source_system>/<source_table_name>/<start_time>/
```

* `<source_system>`: `neon_postgres` or `adls_csv`
* `<start_time>`: format `yyyy-MM-dd_hh:mm:ss`. ADF passes the same value to the notebooks as `landing_timestamp`.

Databricks reads this location through the Unity Catalog volume `caresync_adb.landing.landing_volume`.

---

## Databricks Integration

| Notebook | Path | Parameters from ADF | Returned to ADF |
| --- | --- | --- | --- |
| `landing_to_bronze` | `/CareSync-repo/caresync_adb/landing_to_bronze` | `source_system`, `landing_timestamp`, `table_name` (= `bronze_table_name`), `source_file_format` | n/a |
| `bronze_to_silver` | `/CareSync-repo/caresync_adb/bronze_to_silver` | `landing_timestamp`, `table_name` (= `silver_table_name`), `load_type`, `merge_keys` | `runOutput`, written to `records_written` |
| Gold notebooks | `/CareSync-repo/caresync_adb/gold/<gold_table_name>` | none | `runOutput`, written to `records_written` |

The notebooks run on an existing interactive cluster configured in the `AzureDatabricks1` linked service.

---

## Auditing & Email Alerts

The Logic App receives this payload:

```json
{
  "subject": "DEV | SUCCESS | CARESYNC MASTER RUN ID: <run-id>",
  "email_recepients": "<from global parameter>",
  "body_header": "Ingestion and Transformation for CareSync Project has been completed. Status provided below",
  "body_footer": "For any support, please reach out ...",
  "status_table": [ { "...": "ctrl.audit_log rows for this run" } ]
}
```

The Logic App renders `status_table` as an HTML table and sends the email.

Useful audit query:

```sql
SELECT stage, table_id, status, records_written, start_time, end_time
FROM ctrl.audit_log
WHERE adf_run_id = '<PL_MASTER run id>'
ORDER BY stage, table_id;
```

---

## Linked Services & Datasets

| Linked service | Type | Target | Authentication |
| --- | --- | --- | --- |
| `PostgreSql1` | PostgreSQL V2 | Neon Postgres, database `neondb` (SSL required) | Basic; password from Key Vault secret `postgresql-password` |
| `AzureDataLakeStorage1` | ADLS Gen2 | `caresync4storageaccount` | Factory system-assigned managed identity (no key in definition) |
| `AzureSqlDatabase1` | Azure SQL Database | `CareSync-SQLDB` (encrypt = mandatory) | SQL auth; password from Key Vault secret `CareSyncSQLDB` |
| `AzureDatabricks1` | Azure Databricks | Workspace, existing cluster | Access token from Key Vault secret `DataBricksAccessToken` |
| `AzureKeyVault1` | Azure Key Vault | `Vault4CareSync` | Factory managed identity |

| Dataset | Linked service | Type | Parameters |
| --- | --- | --- | --- |
| `DS_POSTGRESQL` | `PostgreSql1` | PostgreSQL table (query-driven) | none |
| `DS_ASQL_DB` | `AzureSqlDatabase1` | Azure SQL table (query-driven) | none |
| `DS_LANDING` | `AzureDataLakeStorage1` | Parquet (snappy) | `container`, `folder` |
| `DS_CSV_BINARY` | `AzureDataLakeStorage1` | Binary | `container`, `folder` |

---

## Global Parameters

Defined in `factory/caresync-adb.json`:

| Parameter | Purpose |
| --- | --- |
| `env` | Environment label in the email subject (for example `DEV`) |
| `email_recepient` | Recipient(s) of the status email |
| `logic_apps_url` | HTTP trigger URL of the Logic App |

---

## Security

* Database passwords and the Databricks token are **Key Vault secret references**. None are stored in plain text in the JSON.
* The factory uses a **system-assigned managed identity** for Key Vault and ADLS Gen2.
* Grant the factory identity only what it needs: *Key Vault Secrets User* on the vault and *Storage Blob Data Contributor* on the storage account.
* **Recommended:** move `logic_apps_url`, which contains a SAS signature, into Key Vault and rotate the key. Consider switching Databricks and Azure SQL to managed identity authentication.

---

## CI/CD

* ADF Studio is Git-integrated with this GitHub repo. The collaboration branch is `main` and the publish branch is `adf_publish` (`publish_config.json`).
* Workflow: create a feature branch, develop and debug, open a pull request to `main`, review and merge, then **Publish**. Publishing generates ARM templates in `adf_publish`.
* The Databricks repo uses the same feature-branch and pull-request workflow.

---

## Onboarding a New Source

1. Make the source reachable. Reuse the existing linked services, or add one with its secret in Key Vault.
2. Insert a row into `ctrl.table_config` with `source_system`, `source_table_name` or `source_path`, `source_file_format`, `bronze_table_name`, `silver_table_name`, `load_type`, `merge_keys`, `watermark_column`, and `is_active = 1`.
3. For `APPEND` or `MERGE` loads, insert a starting row into `ctrl.watermark` (for example `1900-01-01`).
4. Trigger `PL_MASTER`. No pipeline changes are needed.
5. To add a new Gold table: create the notebook under `/gold/` in the Databricks repo, then add a `table_config` row with `stage = 'SILVER_TO_GOLD'` and `gold_table_name`.

---

## How to Run

**One-time setup**

1. Create the `ctrl` tables and seed data using the scripts in `02_Metadata Table Queries/`.
2. Load the sample data from `01_Sources Data/` into Postgres and the ADLS `source` container.
3. Create the Key Vault secrets `postgresql-password`, `CareSyncSQLDB` and `DataBricksAccessToken`, and grant the factory identity access.
4. In Databricks, clone the `caresync_adb` repo to `/CareSync-repo/caresync_adb` and run the calendar dimension notebook once.

**Each run**

* Trigger `PL_MASTER` with **Debug**, **Trigger now** or a schedule trigger.
* To test incremental loads, upload the incremental CSVs or change rows in Postgres, then run again.
* Check `ctrl.audit_log` and the status email.

---

## Troubleshooting

| Symptom | Check |
| --- | --- |
| A table is not processed | `is_active` and `source_system` (or `stage`) in `ctrl.table_config` |
| An incremental load copies 0 rows or files | `ctrl.watermark.watermark_value` for that `table_id`, and `watermark_column` |
| `landing_to_bronze` cannot find its path | The landing folder (`source_system/source_table_name/start_time`) matches the notebook parameters |
| `MERGE` fails | `merge_keys` exist in the source columns |
| Audit row stuck in `IN_PROGRESS` | The child pipeline was cancelled; look at the run in ADF Monitor |
| No email received | Logic App run history, the `logic_apps_url` value and `email_recepient` |

---

## Tech Stack

Azure Data Factory | ADLS Gen2 | Azure SQL Database | Azure Key Vault | Azure Logic Apps | Azure Databricks | Delta Lake | Unity Catalog | PySpark | PostgreSQL (Neon) | GitHub
