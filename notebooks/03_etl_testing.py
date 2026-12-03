# Databricks notebook source
"""
Notebook 03 - Run the automated test suite.

This notebook runs the Pytest suite against the tables the pipeline
produced, and prints a readable report of every check.

On Databricks the cluster already has Pytest, so the suite runs as it is.
On a local machine install the requirements first:

    pip install -r requirements.txt

Two ways to run the suite are shown below.  The first one, using the
validation functions directly, is the nicest to read in a notebook and is
what you would show in an interview.  The second one runs Pytest itself and
produces the HTML report.
"""

import os
import sys

# ---------------------------------------------------------------------------
# 1. Make the project importable
# ---------------------------------------------------------------------------

_HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
_ROOT = os.path.dirname(_HERE)
for _candidate in (_ROOT, os.getcwd()):
    if os.path.isdir(os.path.join(_candidate, "src")):
        if _candidate not in sys.path:
            sys.path.insert(0, _candidate)
        PROJECT_ROOT = _candidate
        break
else:
    PROJECT_ROOT = _ROOT

print("Project root: %s" % PROJECT_ROOT)

# ---------------------------------------------------------------------------
# 2. Imports
# ---------------------------------------------------------------------------

from src import validations as V
from src.pipeline import (
    BRONZE_CAMPAIGNS,
    BRONZE_CUSTOMERS,
    GOLD_BY_CAMPAIGN,
    GOLD_BY_COUNTRY,
    GOLD_TOTAL,
    SILVER_CAMPAIGNS,
    SILVER_CUSTOMERS,
    SILVER_REJECTED,
    data_dir,
    get_spark,
    read_table,
    run_pipeline,
)

spark = get_spark()
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# 3. Load the tables the pipeline produced
# ---------------------------------------------------------------------------
# The tests check the output of a real pipeline run, so the pipeline is run
# here if the tables are not there yet.  On Databricks the workflow runs
# notebook 02 first, and this step is then a no-op.

def _table_exists(name):
    """True when the table is already in the catalog."""
    try:
        spark.table(name)
        return True
    except Exception:
        return False


if not _table_exists(SILVER_CUSTOMERS):
    print("Tables not found, running the pipeline first...")
    run_pipeline(
        spark,
        os.path.join(data_dir(), "customers.csv"),
        os.path.join(data_dir(), "campaigns.csv"),
    )
    print("")

bronze_customers = read_table(spark, BRONZE_CUSTOMERS)
bronze_campaigns = read_table(spark, BRONZE_CAMPAIGNS)
silver_customers = read_table(spark, SILVER_CUSTOMERS)
silver_campaigns = read_table(spark, SILVER_CAMPAIGNS)
rejected_customers = read_table(spark, SILVER_REJECTED)
gold_total = read_table(spark, GOLD_TOTAL)
gold_by_country = read_table(spark, GOLD_BY_COUNTRY)
gold_by_campaign = read_table(spark, GOLD_BY_CAMPAIGN)

known_campaign_ids = [
    row["campaign_id"] for row in silver_campaigns.select("campaign_id").distinct().collect()
]
silver_ids = [row["customer_id"] for row in silver_customers.select("customer_id").collect()]
bronze_ids = [row["customer_id"] for row in bronze_customers.select("customer_id").collect()]

# The expected outcome is calculated independently from the source CSV by
# the reference implementation in tests/conftest.py.  Importing it here means
# the notebook and the test suite agree on what "correct" means.
sys.path.insert(0, os.path.join(PROJECT_ROOT, "tests"))
from conftest import compute_expected_counts  # noqa: E402

expected = compute_expected_counts()

# ---------------------------------------------------------------------------
# 4. Run the checks and print the report
# ---------------------------------------------------------------------------

results = [
    V.validate_row_count(
        bronze_customers, bronze_customers.count(), name="source record count",
        table="bronze.customers_raw",
    ),
    V.validate_reconciliation(
        bronze_customers.count(),
        silver_customers.count(),
        rejected_customers.count(),
        name="source to target reconciliation",
    ),
    V.validate_no_duplicates(silver_customers, name="no duplicate customer ids"),
    V.validate_no_nulls(
        silver_customers,
        ["customer_id", "first_name", "last_name", "email", "country",
         "registration_date", "campaign_id", "campaign_name", "channel", "budget"],
        name="no NULL values in silver",
    ),
    V.validate_column_types(
        silver_customers,
        expected_types={"registration_date": "date", "budget": "double"},
        name="column data types",
    ),
    V.validate_no_missing_records(
        expected["kept_customer_ids"], silver_ids, name="no missing records"
    ),
    V.validate_no_unexpected_records(
        bronze_ids, silver_ids, name="no unexpected records"
    ),
    V.validate_transformation(silver_customers, name="name and e-mail transformations"),
    V.validate_date_format(silver_customers, name="registration date format"),
    V.validate_filtering(
        silver_customers, known_campaign_ids, name="invalid records filtered out"
    ),
    V.validate_join(silver_customers, name="customer to campaign join"),
    V.validate_aggregation_totals(
        gold_total, gold_by_country, gold_by_campaign,
        expected_total=silver_customers.count(),
        name="gold aggregations",
    ),
    V.validate_freshness(silver_customers, name="data is fresh"),
]

print(V.format_results(results))


# ---------------------------------------------------------------------------
# 5. Run the full Pytest suite
# ---------------------------------------------------------------------------
# The checks above call the validation functions one by one, which is easy
# to read.  This part runs the whole suite the same way it runs on a
# laptop or in CI, and writes the HTML report.

try:
    import pytest

    REPORT_DIR = os.path.join(PROJECT_ROOT, "reports")
    os.makedirs(REPORT_DIR, exist_ok=True)
    REPORT_PATH = os.path.join(REPORT_DIR, "pytest_report.html")

    print("Running the Pytest suite")
    print("========================")
    exit_code = pytest.main(
        [
            os.path.join(PROJECT_ROOT, "tests"),
            "-v",
            "--html=%s" % REPORT_PATH,
            "--self-contained-html",
        ]
    )
    print("")
    print("HTML report written to: %s" % REPORT_PATH)
    print("Exit code: %s (0 means every test passed)" % exit_code)
except ImportError:
    print("Pytest is not installed in this environment, skipping.")
    print("Install it with: pip install pytest pytest-html")
