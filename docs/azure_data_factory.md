# Orchestrating the pipeline with Azure Data Factory

This section is a design note. **No Azure resources have been deployed** and
none are needed to run this project. It explains how the same pipeline could
be scheduled and monitored from Azure Data Factory (ADF) instead of the
Databricks workflow described in the README, because that is a question
that comes up often in interviews.

The goal of the orchestration layer is narrow: run the three notebooks in
order, on a schedule, and report clearly when something fails.

## Architecture

```text
            ┌───────────────────────────────┐
            │  Azure Data Factory pipeline  │
            │  trigger: daily at 06:00 UTC   │
            └───────────────┬───────────────┘
                            │
          ┌─────────────────┼─────────────────┐
          │                 │                 │
   ┌──────▼──────┐  ┌───────▼───────┐  ┌──────▼──────┐
   │ Copy Data   │  │ Databricks   │  │ Databricks  │
   │ activity    │─▶│ Notebook     │─▶│ Notebook    │
   │             │  │ 01 generate  │  │ 02 pipeline │
   └──────┬──────┘  └───────┬───────┘  └──────┬──────┘
          │                 │                 │
   ┌──────▼──────┐          │                 │
   │ Azure Blob  │          │        ┌────────▼────────┐
   │ Storage     │          └───────▶│ Databricks      │
   │ (landing)   │                   │ Notebook 03     │
   └─────────────┘                   │ (automated      │
                                     │  test suite)   │
                                     └─────────────────┘
```

## Components

### 1. Linked services

A linked service is the connection information for a resource. This
pipeline needs three.

| Linked service | Points at | Used by |
|----------------|-----------|---------|
| `LS_AzureBlob_ETL` | The Azure Blob Storage container that holds the incoming CSV files | Copy Data activity |
| `LS_Databricks_ETL` | The Databricks workspace, using an Azure AD service principal or a managed identity | Databricks Notebook activities |
| `LS_AzureBlob_ETL` (linked service for the output path) | The container that receives the generated and processed files | Copy Data activity (sink) |

The Databricks linked service is configured with:

* **Type:** Azure Databricks
* **Workspace URL:** `https://<region>.azuredatabricks.net`
* **Authentication:** Azure Active Directory service principal
  (client id, client secret and tenant id). A managed identity is the
  better choice where the subscription supports it, because there is no
  secret to rotate.
* **Existing cluster:** the All-purpose cluster the notebooks run on.

### 2. Datasets

A dataset describes the data that an activity reads or writes.

| Dataset | Format | Details |
|---------|--------|---------|
| `DS_Customers_CSV` | Delimited text (CSV) | File path `landing/customers.csv`, first row as header, column names as in the source file |
| `DS_Campaigns_CSV` | Delimited text (CSV) | File path `landing/campaigns.csv`, same settings |
| `DS_ETL_Output` | Delimited text (CSV) | File path `landing/generated/`, used as the sink of the Copy Data activity |

### 3. Activities

#### Copy Data activity

Copies the two source CSV files from Blob Storage into the Databricks
workspace, so that the notebooks read from one place and the data is
versioned with the rest of the pipeline.

* **Source:** `DS_Customers_CSV` and `DS_Campaigns_CSV`
* **Sink:** a Databricks workspace folder, for example
  `/Workspace/Shared/etl-testing-databricks/data/`
* **Settings:** file format CSV, header row included, no schema inference
  needed because the pipeline reads every column as text.

The Copy Data activity is the only activity that touches raw files. It does
no transformation at all, which is a deliberate design rule: ADF moves
data, the pipeline transforms it.

#### Databricks Notebook activity

Runs a notebook in the workspace. There are three, one per notebook in
this repository.

| Activity | Notebook | Purpose |
|----------|----------|---------|
| `Generate Data` | `01_generate_data.py` | Writes `customers.csv` and `campaigns.csv` into the workspace `data/` folder. Skipped in production, where the real source files arrive through the Copy Data activity. |
| `Run ETL Pipeline` | `02_etl_pipeline.py` | Runs Extract, Transform and Load, writing the Delta tables. |
| `Run ETL Tests` | `03_etl_testing.py` | Runs the Pytest suite against the tables just written. |

Settings for each activity:

* **Notebook path:** `/Shared/etl-testing-databricks/notebooks/<name>`
* **Base parameters:** none are needed, the notebooks read their paths from
  the workspace layout.
* **Retries:** one retry with a 5 minute interval for the pipeline
  activity. Retries are safe because every table is written with
  `mode="overwrite"`, so a repeated run cannot duplicate data. The test
  suite verifies exactly this property in `test_rerun_does_not_duplicate_data`.
* **Failure behaviour:** `Fail` on the pipeline activity and on the test
  activity. If the tests fail, the pipeline is marked failed, which is what
  stops the reporting layer from picking up bad data.

#### Failure handling

The most valuable thing the orchestration layer adds is the failure path:

* If `Run ETL Pipeline` fails, the test notebook does not run and the
  pipeline stops.
* If `Run ETL Tests` fails, the ADF pipeline stops and alerts are sent.
  The tables still contain the data, but nothing downstream trusts it,
  because the automated checks rejected it.

### 4. Triggers

| Trigger | Type | Schedule | Use |
|---------|------|----------|-----|
| `TR_Marketing_ETL_Daily` | Schedule trigger | Every day at 06:00 UTC | The normal production run |
| `TR_Marketing_ETL_OnDemand` | Manual trigger | none | Re-running the pipeline by hand after a fix |
| `TR_Marketing_ETL_Hourly` | Schedule trigger | Every hour | While the data team is testing changes |

For a real deployment the trigger should also be turned on in
`dependsOn` mode, so that a failed run is retried on the next schedule
rather than being skipped.

## Parameterising the pipeline

To avoid hard-coding values, the notebooks read their paths from the
workspace layout and the environment:

* `ETL_DATA_DIR` overrides the folder the source CSV files are read from.
* `ETL_LAKEHOUSE_DIR` overrides where the Delta tables are written.

In ADF these are passed as notebook base parameters, which the notebook
reads with `dbutils.widgets.get(...)`.

## Why a Databricks workflow is often the better choice

ADF is the right tool when the pipeline is one step in a wider Azure data
estate, especially when data arrives through Azure Data Lake Storage or
Event Grid and other teams' pipelines need to be chained together.

For a pipeline that lives entirely inside Databricks, the native Databricks
workflow (Jobs) is usually simpler: fewer moving parts, no credentials to
manage across two platforms, and the run history is in the same place as
the notebooks and the tables. ADF earns its keep at the boundary between
systems, not inside the platform.

## What ADF does not do here

Worth being clear about in an interview: ADF does not transform any data
and does not validate it. Every rule in this project lives in the PySpark
code, and every check lives in the Pytest suite. Orchestration decides
*when* things run; the pipeline decides *what* is correct. Keeping those
two responsibilities separate is what makes the test suite meaningful.
