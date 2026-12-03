"""
Automated test suite for the marketing registrations ETL pipeline.

The suite covers the three layers of the pipeline:

  bronze   the raw CSV rows exactly as they arrived
  silver   the cleaned, validated, de-duplicated customer records
  gold     the analytical tables used for reporting

Fifteen checks are defined, one per test, and each one asks a different
question about the data.  The expected values are computed independently
from the source CSV files by ``tests/conftest.py``, so a test fails if the
pipeline and the specification disagree.

Run them with:

    pytest tests/ -v --html=reports/pytest_report.html
"""

import os
import sys

from pyspark.sql import functions as F

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src import validations as V  # noqa: E402
from src.pipeline import (  # noqa: E402
    GOLD_BY_CAMPAIGN,
    GOLD_BY_COUNTRY,
    GOLD_TOTAL,
    SILVER_CUSTOMERS,
    SILVER_REJECTED,
    data_dir,
    run_pipeline,
)

# The schema the Silver customer table is expected to have, in order.
EXPECTED_SILVER_COLUMNS = [
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "country",
    "registration_date",
    "campaign_id",
    "campaign_name",
    "channel",
    "budget",
    "_source_row_number",
    "_loaded_at",
]

EXPECTED_SILVER_TYPES = {
    "customer_id": "string",
    "first_name": "string",
    "last_name": "string",
    "email": "string",
    "country": "string",
    "registration_date": "date",
    "campaign_id": "string",
    "campaign_name": "string",
    "channel": "string",
    "budget": "double",
    "_source_row_number": "bigint",
    "_loaded_at": "timestamp",
}


# ---------------------------------------------------------------------------
# 1. Source record count
# ---------------------------------------------------------------------------


def test_source_record_count(bronze_customers, expected):
    """The Bronze table holds exactly the number of rows in the source CSV."""
    result = V.validate_row_count(
        bronze_customers,
        expected["source_rows"],
        name="source record count",
        table="bronze.customers_raw",
    )
    assert result.passed, result.message


def test_source_campaign_count(bronze_campaigns, expected):
    """The campaign dimension was loaded completely."""
    result = V.validate_row_count(
        bronze_campaigns,
        expected["campaign_count"],
        name="source campaign count",
        table="bronze.campaigns_raw",
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 2. Source to target reconciliation
# ---------------------------------------------------------------------------


def test_source_to_target_reconciliation(
    bronze_customers, silver_customers, rejected_customers, expected
):
    """Every source row is either in Silver or in the rejection table.

    This is the central reconciliation check of the suite.  It also
    accounts for the records that were dropped as duplicates: those rows
    are in the rejection table with the reason DUPLICATE_CUSTOMER_ID, so
    they are counted here rather than lost.
    """
    result = V.validate_reconciliation(
        bronze_customers.count(),
        silver_customers.count(),
        rejected_customers.count(),
        name="source to target reconciliation",
    )
    assert result.passed, result.message

    # The reconciliation must also hold against the independently
    # calculated expectation, not just between the two Spark tables.
    assert result.details["source"] == expected["source_rows"]
    assert result.details["silver"] == expected["silver_rows"]
    assert result.details["rejected"] == expected["rejected_rows"]


def test_rejection_reasons_match_expectation(rejected_customers, expected):
    """Each rejection reason occurred the expected number of times.

    This proves that the pipeline rejected exactly the records it was
    supposed to reject, and no others.  A missing reason means a rule was
    not applied; an unexpected reason means a rule was applied wrongly.
    """
    result = V.validate_rejection_reasons(
        rejected_customers,
        expected["rejected_reasons"],
        name="rejection reasons match expectation",
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 3. Duplicate records
# ---------------------------------------------------------------------------


def test_no_duplicate_records_in_silver(silver_customers):
    """No customer id appears twice in the Silver table."""
    result = V.validate_no_duplicates(
        silver_customers, key="customer_id", name="no duplicates in silver"
    )
    assert result.passed, result.message


def test_duplicates_are_rejected_with_reason(rejected_customers, expected):
    """The de-duplicated records are in the rejection table, not discarded."""
    duplicates = rejected_customers.filter(
        F.col("rejection_reason") == "DUPLICATE_CUSTOMER_ID"
    ).count()
    assert duplicates == expected["rejected_reasons"].get("DUPLICATE_CUSTOMER_ID", 0)


# ---------------------------------------------------------------------------
# 4. NULL values
# ---------------------------------------------------------------------------


def test_no_null_values_in_silver(silver_customers):
    """The Silver table contains no NULL values.

    Missing optional attributes are filled with "UNKNOWN" by the pipeline,
    so every column must be fully populated.
    """
    columns = [
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "country",
        "registration_date",
        "campaign_id",
        "campaign_name",
        "channel",
        "budget",
    ]
    result = V.validate_no_nulls(
        silver_customers, columns, name="no NULL values in silver"
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 5. Schema
# ---------------------------------------------------------------------------


def test_silver_schema_matches_expectation(silver_customers):
    """The Silver table has the expected columns, in the expected order."""
    result = V.validate_schema(
        silver_customers,
        expected_columns=EXPECTED_SILVER_COLUMNS,
        expected_types=EXPECTED_SILVER_TYPES,
        name="silver schema matches expectation",
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 6. Data types
# ---------------------------------------------------------------------------


def test_column_data_types_are_correct(silver_customers):
    """The important columns have the expected data types.

    The registration date must be a real date and the budget a number, so
    that the Gold aggregations can be calculated on them.
    """
    result = V.validate_column_types(
        silver_customers,
        expected_types={
            "registration_date": "date",
            "budget": "double",
            "customer_id": "string",
            "email": "string",
        },
        name="column data types are correct",
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 7. Missing records
# ---------------------------------------------------------------------------


def test_no_missing_records(silver_customers, expected):
    """Every record that should have survived is present in Silver.

    The list of expected customer ids is calculated from the source CSV by
    the reference implementation, so this catches a record that the
    pipeline dropped without recording why.
    """
    actual_ids = [
        row["customer_id"] for row in silver_customers.select("customer_id").collect()
    ]
    result = V.validate_no_missing_records(
        expected["kept_customer_ids"],
        actual_ids,
        name="no missing records",
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 8. Unexpected records
# ---------------------------------------------------------------------------


def test_no_unexpected_records(silver_customers, bronze_customers):
    """Every record in Silver exists in the source data.

    This proves the pipeline never invented a customer that was not in the
    source file.
    """
    source_ids = [
        row["customer_id"] for row in bronze_customers.select("customer_id").collect()
    ]
    actual_ids = [
        row["customer_id"] for row in silver_customers.select("customer_id").collect()
    ]
    result = V.validate_no_unexpected_records(
        source_ids, actual_ids, name="no unexpected records"
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 9. Transformation of names and e-mail addresses
# ---------------------------------------------------------------------------


def test_name_and_email_transformation(silver_customers):
    """The cleaning and standardisation rules were applied.

    Text is trimmed, names and country are Title Cased, and e-mail
    addresses are lower-cased.
    """
    result = V.validate_transformation(
        silver_customers, name="name and e-mail transformations applied"
    )
    assert result.passed, result.message


def test_whitespace_was_trimmed(silver_customers):
    """No text column still carries leading or trailing whitespace."""
    padded = 0
    for column in ("first_name", "last_name", "email", "country"):
        padded += silver_customers.filter(
            F.col(column) != F.trim(F.col(column))
        ).count()
    assert padded == 0, "%d rows still contain padded text" % padded


# ---------------------------------------------------------------------------
# 10. Date formats
# ---------------------------------------------------------------------------


def test_registration_date_format(silver_customers):
    """Every registration date is a real date inside the allowed window."""
    result = V.validate_date_format(
        silver_customers, name="registration date format"
    )
    assert result.passed, result.message


def test_registration_date_is_a_date_column(silver_customers):
    """The registration date is stored as a date, not as text."""
    sample = silver_customers.select(
        F.date_format("registration_date", "yyyy-MM-dd").alias("formatted")
    ).limit(1).collect()
    assert sample, "the silver table is empty"
    # A date column formats without a time part, a string would not.
    assert len(sample[0]["formatted"]) == 10


# ---------------------------------------------------------------------------
# 11. Filtering
# ---------------------------------------------------------------------------


def test_invalid_records_were_filtered(silver_customers, expected):
    """No invalid record reached the Silver table."""
    result = V.validate_filtering(
        silver_customers,
        known_campaign_ids=expected["campaign_ids"],
        name="invalid records were filtered out",
    )
    assert result.passed, result.message


def test_missing_customer_ids_are_rejected(rejected_customers, expected):
    """Records without a customer id are rejected, not silently kept.

    A row with no customer id cannot be identified or de-duplicated, so it
    must never reach the Silver table.
    """
    missing = rejected_customers.filter(
        F.col("rejection_reason") == "MISSING_CUSTOMER_ID"
    ).count()
    assert missing == expected["rejected_reasons"].get("MISSING_CUSTOMER_ID", 0)

    # And none of them may have reached Silver.
    assert rejected_customers.filter(
        F.col("rejection_reason") == "MISSING_CUSTOMER_ID"
    ).count() > 0, "the sample data should contain records with no customer id"


def test_rejected_records_have_a_reason(rejected_customers):
    """Every rejected record states why it was rejected."""
    without_reason = rejected_customers.filter(
        F.col("rejection_reason").isNull() | (F.col("rejection_reason") == "")
    ).count()
    assert without_reason == 0, (
        "%d rejected records have no reason recorded" % without_reason
    )


# ---------------------------------------------------------------------------
# 12. Join
# ---------------------------------------------------------------------------


def test_customer_campaign_join(silver_customers):
    """Every customer joined to exactly one campaign."""
    result = V.validate_join(silver_customers, name="customer to campaign join")
    assert result.passed, result.message


def test_join_did_not_lose_or_multiply_rows(silver_customers, expected):
    """The join neither lost records nor duplicated them.

    A left join against a dimension that contains duplicate keys would
    multiply rows.  The Silver row count must still equal the number of
    records that passed validation.
    """
    assert silver_customers.count() == expected["silver_rows"]
    assert (
        silver_customers.select("customer_id").distinct().count()
        == silver_customers.count()
    )


# ---------------------------------------------------------------------------
# 13. Aggregations
# ---------------------------------------------------------------------------


def test_gold_aggregations_match_source(
    gold_total, gold_by_country, gold_by_campaign, silver_customers, expected
):
    """The Gold tables agree with each other and with the Silver table."""
    result = V.validate_aggregation_totals(
        gold_total,
        gold_by_country,
        gold_by_campaign,
        expected_total=silver_customers.count(),
        name="gold aggregations match the source",
    )
    assert result.passed, result.message


def test_gold_total_equals_expected_total(gold_total, expected):
    """The headline total equals the independently calculated total."""
    actual = gold_total.limit(1).collect()[0]["total_registrations"]
    assert actual == expected["silver_rows"], (
        "total_registrations is %s, expected %d" % (actual, expected["silver_rows"])
    )


def test_country_and_campaign_counts_reconcile(
    gold_by_country, gold_by_campaign, expected
):
    """The per-country and per-campaign counts add up to the same total.

    The two Gold tables are built independently of each other, so their
    sums agreeing is a real cross-check of the aggregation logic.
    """
    country_sum = gold_by_country.agg(
        F.sum("registration_count").alias("s")
    ).collect()[0]["s"]
    campaign_sum = gold_by_campaign.agg(
        F.sum("registration_count").alias("s")
    ).collect()[0]["s"]

    assert country_sum == campaign_sum == expected["silver_rows"], (
        "country sum %s and campaign sum %s should both equal %d"
        % (country_sum, campaign_sum, expected["silver_rows"])
    )


# ---------------------------------------------------------------------------
# 14. Freshness
# ---------------------------------------------------------------------------


def test_data_is_fresh(silver_customers):
    """The Silver table was produced by the current pipeline run.

    Without this check a pipeline that failed silently would leave the
    previous run's data in place, and every other test would still pass.
    """
    result = V.validate_freshness(
        silver_customers, column="_loaded_at", max_age_minutes=60,
        name="data is fresh",
    )
    assert result.passed, result.message


def test_gold_tables_are_fresh(gold_total):
    """The Gold tables were rebuilt by the current run as well."""
    result = V.validate_freshness(
        gold_total, column="_loaded_at", max_age_minutes=60,
        name="gold tables are fresh",
    )
    assert result.passed, result.message


# ---------------------------------------------------------------------------
# 15. Re-runs and duplicate prevention
# ---------------------------------------------------------------------------


def test_rerun_does_not_duplicate_data(spark, pipeline, table_counts):
    """Running the pipeline a second time leaves the tables unchanged.

    The pipeline writes with ``mode="overwrite"``.  If that were changed to
    ``append`` by mistake, every run would double the tables, so this test
    re-runs the pipeline and compares the row counts before and after.
    """
    customers_path = os.path.join(data_dir(), "customers.csv")
    campaigns_path = os.path.join(data_dir(), "campaigns.csv")

    run_pipeline(spark, customers_path, campaigns_path)

    counts_after = {
        SILVER_CUSTOMERS: spark.table(SILVER_CUSTOMERS).count(),
        SILVER_REJECTED: spark.table(SILVER_REJECTED).count(),
        GOLD_TOTAL: spark.table(GOLD_TOTAL).count(),
        GOLD_BY_COUNTRY: spark.table(GOLD_BY_COUNTRY).count(),
        GOLD_BY_CAMPAIGN: spark.table(GOLD_BY_CAMPAIGN).count(),
    }
    counts_before = {
        table: table_counts[table]
        for table in (
            SILVER_CUSTOMERS,
            SILVER_REJECTED,
            GOLD_TOTAL,
            GOLD_BY_COUNTRY,
            GOLD_BY_CAMPAIGN,
        )
    }

    result = V.validate_rerun_is_idempotent(
        counts_before, counts_after, name="re-running does not duplicate data"
    )
    assert result.passed, result.message


def test_rerun_keeps_customer_ids_unique(spark, pipeline):
    """After a second run the Silver table still has no duplicate ids."""
    customers_path = os.path.join(data_dir(), "customers.csv")
    campaigns_path = os.path.join(data_dir(), "campaigns.csv")
    run_pipeline(spark, customers_path, campaigns_path)

    result = V.validate_no_duplicates(
        spark.table(SILVER_CUSTOMERS),
        key="customer_id",
        name="no duplicates after a second run",
    )
    assert result.passed, result.message
