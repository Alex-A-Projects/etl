# Databricks notebook source
"""
Notebook 02 - Run the ETL pipeline.

This notebook runs the Extract -> Transform -> Load pipeline and prints the
reconciliation figures.  The actual logic lives in ``src/pipeline.py`` so
that the same code runs here, in the test suite and on your laptop.

On Databricks the notebook uses the cluster's own Spark session.  Locally
it creates one and enables the Delta Lake extension.

Steps
-----
1. Add the project folder to the Python path.
2. Run the pipeline.
3. Print the summary and the contents of every table.
"""

import os
import sys

# ---------------------------------------------------------------------------
# 1. Make the project importable
# ---------------------------------------------------------------------------
# On Databricks the notebook and the src/ folder live side by side in the
# workspace. Locally they live side by side in the project folder. Either
# way, two levels up from the notebook is the project root.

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
# 3. Run the pipeline
# ---------------------------------------------------------------------------

CUSTOMERS_PATH = os.path.join(data_dir(), "customers.csv")
CAMPAIGNS_PATH = os.path.join(data_dir(), "campaigns.csv")

print("Source customers : %s" % CUSTOMERS_PATH)
print("Source campaigns : %s" % CAMPAIGNS_PATH)
print("")

summary = run_pipeline(spark, CUSTOMERS_PATH, CAMPAIGNS_PATH)

print("Pipeline summary")
print("----------------")
print("Source rows   : %d" % summary["source_rows"])
print("Silver rows   : %d" % summary["silver_rows"])
print("Rejected rows : %d" % summary["rejected_rows"])
print("Reconciled    : %s" % summary["reconciled"])
print("Run at        : %s" % summary["run_timestamp"])

# ---------------------------------------------------------------------------
# 4. Inspect the results
# ---------------------------------------------------------------------------

print("")
print("Rejection reasons")
print("-----------------")
(
    read_table(spark, SILVER_REJECTED)
    .groupBy("rejection_reason")
    .count()
    .orderBy("rejection_reason")
    .show(truncate=False)
)

print("Silver sample")
print("-------------")
read_table(spark, SILVER_CUSTOMERS).show(5, truncate=False)

print("Gold: total registrations")
print("--------------------------")
read_table(spark, GOLD_TOTAL).show(truncate=False)

print("Gold: registrations by country")
print("------------------------------")
read_table(spark, GOLD_BY_COUNTRY).show(truncate=False)

print("Gold: registrations by campaign")
print("-------------------------------")
read_table(spark, GOLD_BY_CAMPAIGN).show(truncate=False)

# ---------------------------------------------------------------------------
# 5. Reconcile with SQL
# ---------------------------------------------------------------------------
# The same reconciliation written as plain SQL, which is how a data
# engineer would check it in a query window.

print("Reconciliation in SQL")
print("---------------------")
spark.sql(
    """
    SELECT
        (SELECT COUNT(*) FROM {bronze}) AS source_rows,
        (SELECT COUNT(*) FROM {silver}) AS silver_rows,
        (SELECT COUNT(*) FROM {rejected}) AS rejected_rows,
        (SELECT COUNT(*) FROM {bronze})
          - (SELECT COUNT(*) FROM {silver})
          - (SELECT COUNT(*) FROM {rejected}) AS unaccounted_rows
    """.format(
        bronze=BRONZE_CUSTOMERS,
        silver=SILVER_CUSTOMERS,
        rejected=SILVER_REJECTED,
    )
).show(truncate=False)

print("Tables created:")
for _table in (
    BRONZE_CUSTOMERS,
    BRONZE_CAMPAIGNS,
    SILVER_CUSTOMERS,
    SILVER_CAMPAIGNS,
    SILVER_REJECTED,
    GOLD_TOTAL,
    GOLD_BY_COUNTRY,
    GOLD_BY_CAMPAIGN,
):
    print("  %s" % _table)
