# Marketing Registration Pipeline — ETL Testing with PySpark and Databricks

A complete, scheduled ETL project with an automated test suite, built to
demonstrate practical knowledge of Python, SQL, PySpark, Delta Lake,
Databricks, ETL design, data reconciliation and automated data quality
testing.

---

## The whole project in plain English

**The problem.** Every morning two systems export their data: the CRM
exports who signed up, the campaign manager exports the campaigns. Neither
export is trustworthy on its own. Joined carelessly, you get signups
attributed to campaigns that don't exist, the same person counted twice, and
dates that quietly turn into blanks. Every number the marketing team reports
on inherits those errors.

**The pipeline.** Three steps: copy the raw files, clean them up, count them
up. See [How it works](#how-it-works) for the detail.

1,000 rows arrive. 840 come out clean, 160 are rejected, and **1,000 = 840 + 160,
always**. That is the whole point. Keeping rejects with a reason turns "where
did my data go?" from a question into subtraction.

**The testing.** It answers one question: *are the numbers right?* The
expected answers are worked out **twice** — once by the pipeline in Spark, and
once separately in plain Python straight from the source CSV. Two independent
answers to the same question, so if they ever disagree, a test fails.
Comparing the pipeline against itself would pass even if the pipeline were
completely broken.

Twelve of the tests go further and break the data on purpose, to prove the
checks really do fail when something is wrong.

| | |
|---|---|
| **Source** | 2 CSV files, 1,000 + 10 rows, 255 deliberate defects |
| **Output** | 8 Delta tables across Bronze / Silver / Gold |
| **Runs** | Daily at 06:00 UTC as a 3-task Databricks workflow |
| **Guarantee** | 1,000 source rows reconcile to 840 clean + 160 rejected |
| **Proof** | 40 tests passing, including 12 that check the checks |

---

## The business behind it

A marketing organisation runs ten campaigns across ten channels and tracks
every customer registration against them. Two systems own that data:

* the **CRM** exports the registrations,
* the **campaign manager** exports the campaign definitions.

This project delivers the missing piece: a **scheduled pipeline** that ingests
both exports, cleans and validates them against a written set of rules, and
publishes three reporting tables on Databricks. A test suite runs as part of
the same job, so a run that would corrupt the numbers fails loudly instead of
publishing.

### Who uses the output

| Consumer | Question it answers |
|----------|--------------------|
| Campaign managers | Which campaign actually drove registrations, and how many |
| Regional planners | Where demand is coming from, to weight next quarter's spend |
| Finance | Channel budget against registrations, to judge return |

---

## Where the data comes from

Two CSV files land in a shared folder each morning. They are treated as
**untrusted text** — every column arrives as a string, because type
conversion is part of what the pipeline is being tested for.

| Source file | Rows | Columns | Owner |
|-------------|------|---------|-------|
| `data/customers.csv` | 1,000 | `customer_id`, `first_name`, `last_name`, `email`, `country`, `registration_date`, `campaign_id` | CRM registration export |
| `data/campaigns.csv` | 10 | `campaign_id`, `campaign_name`, `channel`, `budget` | Campaign manager export |

A registration whose `campaign_id` is not in `campaigns.csv` cannot be
attributed to anyone, so it is rejected rather than reported against a
campaign that does not exist.

The exports are deliberately dirty. A seeded generator builds them with
**255 defects across 12 classes** — duplicate customers, blank fields,
malformed e-mail addresses, impossible dates, padded text and unknown
campaign ids — and checks that each defect genuinely breaks its rule before
writing the file. Real CRM exports are just as untidy; this one is at least
honest about it, which is what makes the pipeline testable.

---

## Where the data goes

Eight Delta tables in three layers, in the `bronze`, `silver` and `gold`
schemas of the Databricks catalog:

| Layer | Table | Rows | What it holds |
|-------|-------|------|---------------|
| Bronze | `bronze.customers_raw` | 1,000 | registrations exactly as they arrived, all text |
| Bronze | `bronze.campaigns_raw` | 10 | campaigns exactly as they arrived |
| Silver | `silver.customers_clean` | 840 | clean, validated, de-duplicated, joined to a campaign |
| Silver | `silver.customers_rejected` | 160 | every discarded row, with the reason it was discarded |
| Silver | `silver.campaigns_clean` | 10 | cleaned campaign dimension |
| Gold | `gold.total_registrations` | 1 | headline total |
| Gold | `gold.registrations_by_country` | 13 | registrations per country |
| Gold | `gold.registrations_by_campaign` | 10 | registrations per campaign |

The three **Gold** tables are what the organisation actually reports on. They
are visible in the Databricks Catalog sidebar, or queryable with
`spark.sql("SELECT * FROM gold.registrations_by_country")`.

---

## How it is triggered

**Scheduled, on Databricks.** Three notebooks run as one workflow job, chained
by dependency, on a daily trigger at 06:00 UTC:

```text
generate-data  ──▶  etl-pipeline  ──▶  etl-tests
01_generate_data.py   02_etl_pipeline.py   03_etl_testing.py
```

The tests are a task in the same job, not a separate step. A run that would
publish wrong numbers fails the job and nothing downstream trusts the tables.
Because the pipeline writes with `mode="overwrite"`, a retry after a failure
can never duplicate data.

**Interactively, from a laptop:**

```bash
python notebooks/01_generate_data.py   # generate the source CSVs
python src/pipeline.py                  # run the pipeline
pytest tests/ -v --html=reports/pytest_report.html --self-contained-html
```

**From Azure Data Factory** — a design note, not a deployment. ADF could
orchestrate the same pipeline with a Copy Data activity landing the exports
into the workspace and Databricks Notebook activities running the notebooks,
on its own schedule. See
[`docs/azure_data_factory.md`](docs/azure_data_factory.md) for the linked
services, datasets, activities and triggers involved, and for why a native
Databricks workflow is usually the simpler choice when the pipeline lives
entirely inside the platform.

---

## How it works

### The three steps

**Step 1 — Copy them as-is.** We don't touch anything yet. We just park the
raw files in "Bronze" so there's always a copy of exactly what arrived. If
the pipeline breaks tomorrow, we can go back and see what came in.

**Step 2 — Clean it up.** Now we fix the data:

- Chop off the extra spaces around names and emails
- Make "JOHN" and "john" look the same
- Turn the date text into a real date
- Delete people who signed up twice (keep the first one)
- Look up each signup's campaign name

And the important bit: if a row is too broken to trust, we don't throw it
away. We put it in a separate "rejected" table with a note saying why — bad
email, missing date, unknown campaign, duplicate. So nothing disappears.

**Step 3 — Count things up.** We make the three reporting tables:

- How many signups in total
- How many signups per country
- How many signups per campaign

```text
data/customers.csv  ──▶  Bronze  ──▶  Silver   ──▶  Gold
data/campaigns.csv  ──▶          ──▶  + rejects
     (1,000 rows)                     (840 + 160)
```

## Architecture

```text
┌──────────────────────────────────────────────────────────────────┐
│                        SOURCE (Git repository)                   │
│                                                                  │
│  data/customers.csv (1,000 rows, 255 defective)                 │
│  data/campaigns.csv (10 campaigns)                              │
└───────────────────────────┬──────────────────────────────────────┘
                            │
┌───────────────────────────▼──────────────────────────────────────┐
│  notebooks/01_generate_data.py   generate the source CSVs         │
└───────────────────────────┬──────────────────────────────────────┘
                            │
┌───────────────────────────▼──────────────────────────────────────┐
│  notebooks/02_etl_pipeline.py    runs src/pipeline.py             │
│                                                                  │
│  EXTRACT     customers.csv ──▶ bronze.customers_raw              │
│              campaigns.csv ──▶ bronze.campaigns_raw              │
│                                                                  │
│  TRANSFORM   trim ▸ title case ▸ lower case ▸ parse date         │
│              ▸ validate ▸ de-duplicate ▸ join campaign           │
│                                                                  │
│              valid   ──▶ silver.customers_clean      (840 rows)  │
│              rejects ──▶ silver.customers_rejected   (160 rows)  │
│              campaigns──▶ silver.campaigns_clean      (10 rows)   │
│                                                                  │
│  LOAD        silver.customers_clean ──▶ gold.total_registrations │
│                                       gold.registrations_by_country│
│                                       gold.registrations_by_campaign│
└───────────────────────────┬──────────────────────────────────────┘
                            │
┌───────────────────────────▼──────────────────────────────────────┐
│  notebooks/03_etl_testing.py    runs the Pytest suite             │
│                                                                  │
│  tests/test_etl.py            28 functional tests                │
│  tests/test_negative_defects.py  12 negative tests               │
│  src/validations.py           the reusable checks                │
│  tests/conftest.py            expected values, calculated        │
│                               independently from the source CSV  │
│                                                                  │
│  Output: reports/pytest_report.html                             │
└──────────────────────────────────────────────────────────────────┘
```

## Technologies

| Tool | Version | Why |
|------|---------|-----|
| Python | 3.9+ | The pipeline and the tests |
| PySpark | 3.5.1 | The processing engine |
| Delta Lake | 3.2.0 | The table format for Bronze, Silver and Gold |
| SQL | Spark SQL | Aggregation and the validation queries |
| Pytest | 8.3.4 | The test framework |
| pytest-html | 4.1.1 | The HTML test report |
| Databricks | Free Edition | The cloud target, with Delta built in |

## Project layout

```text
etl-testing-databricks/
├── data/
│   ├── customers.csv              1,000 records with 255 deliberate defects
│   └── campaigns.csv              10 marketing campaigns
├── notebooks/
│   ├── 01_generate_data.py        generate the source CSVs
│   ├── 02_etl_pipeline.py         run Extract, Transform and Load
│   └── 03_etl_testing.py          run the automated tests
├── src/
│   ├── pipeline.py                the ETL logic, shared by everything
│   └── validations.py             reusable validation functions
├── tests/
│   ├── conftest.py                fixtures and the independent reference logic
│   ├── test_etl.py                the 15 functional test groups
│   └── test_negative_defects.py   tests proving the checks detect defects
├── sql/
│   └── validation_queries.sql     the same checks written in SQL
├── docs/
│   ├── test_cases.md              every test case and its expected result
│   ├── data_mapping.md            source to target mapping and the rules
│   └── azure_data_factory.md      how ADF could orchestrate this
├── reports/
│   ├── pytest_report.html         the HTML test report
│   └── pytest_report_with_defect.html   the report from the mutation run
├── requirements.txt
├── pytest.ini
├── .gitignore
└── README.md
```

## Transformation rules

The full detail is in [`docs/data_mapping.md`](docs/data_mapping.md). In
summary:

| Area | Rule |
|------|------|
| Whitespace | Leading and trailing whitespace trimmed, internal runs collapsed to one space |
| Names, country | Converted to Title Case |
| E-mail | Converted to lower case, must match a strict pattern |
| Customer, campaign ids | Converted to upper case |
| Registration date | Parsed to a real date in `yyyy-MM-dd` form, within 2020-01-01 .. 2025-12-31 |
| De-duplication | One row per customer id, the first occurrence wins, the rest are rejected |
| Missing customer id | Rejected: the row cannot be identified or de-duplicated without it |
| Missing optional values | `first_name`, `last_name` and `country` are filled with `UNKNOWN` |
| Missing or invalid required values | The row is rejected with a reason |
| Join | Left join to the campaign dimension, unknown campaigns are rejected |

Rejected rows are never thrown away. They are written to
`silver.customers_rejected` with one of seven reasons, which is what makes
the reconciliation possible.

### The reconciliation identity

```text
bronze.customers_raw  =  silver.customers_clean  +  silver.customers_rejected
      1,000                      840                        160
```

The 160 rejected rows cover both the 120 records that failed validation and
the 40 that were removed as duplicates. Nothing is lost.

## Running it locally

### Prerequisites

* Python 3.9 or newer
* A Java runtime. Spark runs on the JVM, so this is required even though
  the code is Python. **Java 17 is recommended**; Java 8 and 11 also work.
  On Databricks the runtime already includes a JVM, so nothing is needed
  there.

  Spark 3.5 officially supports Java 8, 11 and 17. Newer JDKs (21 and
  above) work too, but need one extra flag, because they removed the
  `Subject.getSubject` behaviour that Spark's user-lookup code relies on.
  That flag is already set for you in `get_spark()`:

  ```python
  .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
  ```

  If you see `UnsupportedOperationException: getSubject is supported only
  if a security manager is allowed`, you are on a JDK that needs that flag
  and the setting is not being applied.

> **Why does Java matter in a Python project?**
> PySpark is only the client. The DataFrame and SQL code is compiled and
> executed by the JVM, and the Delta Lake table format is a JVM library as
> well. The Databricks runtime has the same architecture, which is why the
> identical pipeline code runs unchanged in both places.

### Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Run everything

```bash
# 1. generate the source data (already committed, but this proves it works)
python notebooks/01_generate_data.py

# 2. run the pipeline
python src/pipeline.py

# 3. run the tests and build the HTML report
pytest tests/ -v --html=reports/pytest_report.html --self-contained-html
```

Open `reports/pytest_report.html` in a browser to see the result.

### What you should see

```text
Source rows    : 1000
Silver rows    : 840
Rejected rows  : 160
Reconciled     : True

40 passed in 52.18s
```

The run takes about a minute, most of which is Spark starting up.

## Running it on Databricks Free Edition

### 1. Get a workspace

Sign up for the free edition at
<https://databricks.com/login> and create a workspace and an All-purpose
cluster. The free edition includes a small cluster that is enough for this
project.

### 2. Upload the project

In the workspace, create a folder called `etl-testing-databricks` and
upload the repository into it, so the layout looks like this:

```text
/Users/<your email>/etl-testing-databricks/
├── data/
│   ├── customers.csv
│   └── campaigns.csv
├── notebooks/
│   ├── 01_generate_data.py
│   ├── 02_etl_pipeline.py
│   └── 03_etl_testing.py
├── src/
│   ├── pipeline.py
│   └── validations.py
├── tests/
│   ├── conftest.py
│   ├── test_etl.py
│   └── test_negative_defects.py
└── ...
```

Upload the `.py` files through **Workspace → Add file → Upload files**, or
use the Databricks CLI:

```bash
databricks fs cp -r ./etl-testing-databricks \
  /Users/<your email>/etl-testing-databricks
```

### 3. Run the notebooks

Create a notebook and attach it to your cluster, or open the uploaded
`.py` files directly (Databricks opens a `.py` file as a notebook). Run
them in this order:

1. **`01_generate_data.py`** writes the two CSV files into the workspace
   `data/` folder.
2. **`02_etl_pipeline.py`** runs the pipeline and prints the reconciliation.
3. **`03_etl_testing.py`** runs the test suite and prints a report.

Each notebook adds the project root to `sys.path` itself, so there is no
setup cell to paste.

### 4. Look at the tables

The tables are created in the `bronze`, `silver` and `gold` schemas of the
default catalog. In a notebook:

```python
spark.sql("SELECT * FROM silver.customers_clean").show()
spark.sql("SELECT * FROM silver.customers_rejected").show()
spark.sql("SELECT * FROM gold.registrations_by_country").show()
```

Or use the **Catalog** sidebar in the workspace to browse them, or
**SQL → Query editor** to run the queries in `sql/validation_queries.sql`.

### 5. Schedule it with a Databricks workflow

1. Go to **Workflows** in the workspace sidebar and click **Create**.
2. Give it a name such as `marketing-registrations-etl`.
3. Add three tasks in order, each of type **Notebook**:
   * `generate-data` → `01_generate_data.py`
   * `etl-pipeline` → `02_etl_pipeline.py`
   * `etl-tests` → `03_etl_testing.py`
4. Set **Depends on** so that `etl-pipeline` depends on `generate-data`
   and `etl-tests` depends on `etl-pipeline`.
5. Under **Job settings → Schedules**, add a daily trigger, for example
   `0 6 * * * ?` for 06:00 UTC every day.
6. Click **Validate** and then **Create**.

## The test suite

40 automated checks in two groups. **28 functional** tests confirm the output
is correct. **12 negative** tests deliberately break the data and confirm the
checks notice.

### The 15 test groups

| # | Test group | Question it answers |
|---|------------|---------------------|
| 1 | Source record count | Did we read the whole source file? |
| 2 | Source to target reconciliation | Did every row either reach Silver or get rejected? |
| 3 | Duplicate record detection | Does each customer appear exactly once? |
| 4 | NULL value validation | Are there gaps in the Silver table? |
| 5 | Schema validation | Has the table structure changed? |
| 6 | Data type validation | Are the columns stored in the right types? |
| 7 | Missing record detection | Was a valid record dropped without being rejected? |
| 8 | Unexpected target record detection | Did the pipeline invent data? |
| 9 | Name and e-mail transformation | Were the cleaning rules applied? |
| 10 | Date format validation | Is every date real and correctly typed? |
| 11 | Data filtering validation | Did any invalid record reach Silver? |
| 12 | Join validation | Did every customer find exactly one campaign? |
| 13 | Aggregation validation | Do the Gold tables agree with Silver? |
| 14 | Data freshness | Were the tables rebuilt by the current run? |
| 15 | Re-run and duplicate prevention | What happens on a second run? |

### The idea that makes the tests worth having

The expected values are **not** read back from the pipeline. They are
recalculated in plain Python straight from `data/customers.csv`, using the
documented rules in `tests/conftest.py`. The pipeline and the reference
implementation are therefore two independent expressions of the same
specification, and the tests fail when they disagree.

That is the difference between a test suite and a smoke test.

### Negative tests

`tests/test_negative_defects.py` deliberately breaks the data and asserts
that the matching check reports a failure. A suite that only ever sees
good data cannot show that it works.

### How the checks were proven

The suite was validated by breaking the pipeline on purpose:

| Mutation | Result |
|----------|--------|
| De-duplication disabled (keep 2 rows per id) | 10 tests failed, including reconciliation (`880 != 840`), duplicate detection and join validation |
| E-mail validation disabled | 6 tests failed, including the filtering check (`30 rows have an invalid e-mail`) and the rejection reason check |

Both mutations were reverted and the full suite passes again.

## Documentation

* [`docs/test_cases.md`](docs/test_cases.md) - every test case with its
  expected result
* [`docs/data_mapping.md`](docs/data_mapping.md) - source to target
  mapping, the transformation rules and the reconciliation identity
* [`docs/azure_data_factory.md`](docs/azure_data_factory.md) - how Azure
  Data Factory could orchestrate this pipeline (design only, nothing
  deployed)

## Interview talking points

A few things worth being able to explain about this project:

* **Why a rejection table.** Discarding bad rows looks tidy but destroys
  the ability to reconcile. Keeping them with a reason turns "where did
  my data go?" into arithmetic.
* **Why the expected values are computed independently.** Comparing the
  pipeline against itself proves nothing. The reference implementation in
  `tests/conftest.py` is a second, independent expression of the
  specification.
* **Why the date validation is arithmetic rather than a Spark parse.**
  Spark's default parser throws on some malformed values, and the
  behaviour depends on a cluster setting. Doing the calendar check
  explicitly means the same code behaves identically everywhere. This was
  verified by running the whole pipeline with
  `spark.sql.legacy.timeParserPolicy` forced to `EXCEPTION`, the strictest
  setting: the results were byte-for-byte identical (1,000 / 840 / 160),
  because the arithmetic check runs before the parser is ever reached.
  That matters in practice, because older Databricks runtimes default to
  `EXCEPTION` and newer ones default to `CORRECTED`.
* **Why the freshness check exists.** Without it, a pipeline that fails
  silently leaves yesterday's data in place and every other test still
  passes.
* **Why re-running is tested.** Tables written with `append` instead of
  `overwrite` double on every run. The test suite re-runs the pipeline
  and compares the counts.
* **Why negative tests matter.** They prove the checks have teeth. If one
  of them breaks, a validation has become decorative.

## Status

| Part | Status |
|------|--------|
| Data generation, pipeline, test suite | Verified locally, 40 tests passing |
| SQL validation queries | Verified locally, all 16 statements execute and return the expected values |
| Mutation testing of the suite | Verified locally, two mutations, both correctly detected |
| Portability under the strict `EXCEPTION` date policy | Verified locally, identical results |
| Databricks Free Edition execution | **Not yet run.** Needs a Databricks account and a cluster. The code is written to run unchanged there, and the Delta, Spark and Pytest versions match the Databricks runtime, but it has not been executed in the cloud. |
| Azure Data Factory | Design documentation only. Nothing has been deployed. |

## Licence

MIT
