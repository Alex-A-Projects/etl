"""
Negative tests: proof that the validation framework actually catches defects.

A test suite that only ever sees good data cannot show that it works.
These tests deliberately break the data in a controlled way and then assert
that the matching validation check reports a failure.

This is the most important part of the suite from a QA point of view.  If
one of these tests failed, it would mean a validation check has become
useless and is passing everything.

Run them with:

    pytest tests/test_negative_defects.py -v
"""

import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.window import Window

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src import validations as V  # noqa: E402


def test_negative_detects_duplicate_customer_ids(spark, silver_customers):
    """A duplicated customer id must be reported as a failure.

    The check is run against a copy of the Silver table that has one extra
    row with an id that already exists.
    """
    # Take an existing row unchanged, so its customer id really is a
    # duplicate of a row that is already there.
    duplicate = silver_customers.limit(1)
    corrupted = silver_customers.unionByName(duplicate)

    result = V.validate_no_duplicates(
        corrupted, key="customer_id", name="duplicate detection"
    )
    assert not result.passed, (
        "the duplicate check failed to notice an injected duplicate"
    )
    assert result.details["duplicates"] == 1


def test_negative_detects_null_values(spark, silver_customers):
    """A NULL value must be reported as a failure."""
    corrupted = silver_customers.withColumn(
        "email", F.when(F.row_number().over(
            Window.orderBy("customer_id")
        ) == 1, F.lit(None)).otherwise(F.col("email"))
    )

    result = V.validate_no_nulls(
        corrupted, ["email"], name="null detection"
    )
    assert not result.passed, "the NULL check failed to notice an injected NULL"
    assert result.details["null_counts"]["email"] == 1


def test_negative_detects_invalid_email(spark, silver_customers):
    """An invalid e-mail address must be reported as a failure."""
    corrupted = silver_customers.withColumn(
        "email", F.when(F.row_number().over(
            Window.orderBy("customer_id")
        ) == 1, F.lit("this-is-not-an-email")).otherwise(F.col("email"))
    )

    result = V.validate_filtering(
        corrupted,
        known_campaign_ids=[
            row["campaign_id"]
            for row in silver_customers.select("campaign_id").distinct().collect()
        ],
        name="invalid e-mail detection",
    )
    assert not result.passed, (
        "the filtering check failed to notice an invalid e-mail address"
    )


def test_negative_detects_untrimmed_text(spark, silver_customers):
    """Text that still has padding must be reported as a failure."""
    corrupted = silver_customers.withColumn(
        "first_name", F.when(F.row_number().over(
            Window.orderBy("customer_id")
        ) == 1, F.lit("  Padded  ")).otherwise(F.col("first_name"))
    )

    result = V.validate_transformation(corrupted, name="whitespace detection")
    assert not result.passed, (
        "the transformation check failed to notice untrimmed text"
    )


def test_negative_detects_broken_reconciliation():
    """A count that does not add up must be reported as a failure."""
    result = V.validate_reconciliation(
        source_count=1000, silver_count=800, rejected_count=100,
        name="reconciliation detection",
    )
    assert not result.passed, (
        "the reconciliation check passed even though 100 rows were unaccounted for"
    )


def test_negative_detects_wrong_aggregation(spark, silver_customers):
    """A Gold total that disagrees with Silver must be reported."""
    broken_total = spark.createDataFrame(
        [(9999,)], ["total_registrations"]
    )
    by_country = silver_customers.groupBy("country").agg(
        F.count(F.lit(1)).alias("registration_count")
    )
    by_campaign = silver_customers.groupBy("campaign_id").agg(
        F.count(F.lit(1)).alias("registration_count")
    )

    result = V.validate_aggregation_totals(
        broken_total,
        by_country,
        by_campaign,
        expected_total=silver_customers.count(),
        name="aggregation detection",
    )
    assert not result.passed, (
        "the aggregation check passed even though the totals disagree"
    )


def test_negative_detects_missing_record():
    """A record that is absent from the target must be reported."""
    result = V.validate_no_missing_records(
        expected_ids=["CUST-00001", "CUST-00002", "CUST-00003"],
        actual_ids=["CUST-00001", "CUST-00002"],
        name="missing record detection",
    )
    assert not result.passed, (
        "the missing record check failed to notice an absent record"
    )
    assert result.details["missing_count"] == 1


def test_negative_detects_unexpected_record():
    """A record that is not in the source must be reported."""
    result = V.validate_no_unexpected_records(
        source_ids=["CUST-00001", "CUST-00002"],
        actual_ids=["CUST-00001", "CUST-00002", "CUST-99999"],
        name="unexpected record detection",
    )
    assert not result.passed, (
        "the unexpected record check failed to notice an unknown record"
    )


def test_negative_detects_stale_data(spark, silver_customers):
    """Data that was not loaded recently must be reported as stale."""
    stale = silver_customers.withColumn(
        "_loaded_at", F.lit("2020-01-01 00:00:00").cast("timestamp")
    )

    result = V.validate_freshness(
        stale, column="_loaded_at", max_age_minutes=60, name="staleness detection"
    )
    assert not result.passed, (
        "the freshness check failed to notice data that is years old"
    )


def test_negative_detects_non_idempotent_rerun():
    """Row counts that change between runs must be reported."""
    result = V.validate_rerun_is_idempotent(
        counts_before={"silver.customers_clean": 852, "gold.total_registrations": 1},
        counts_after={"silver.customers_clean": 1704, "gold.total_registrations": 2},
        name="idempotency detection",
    )
    assert not result.passed, (
        "the re-run check failed to notice that the tables grew"
    )


def test_negative_detects_wrong_rejection_reasons(spark, rejected_customers):
    """A rejection reason breakdown that does not match must be reported."""
    result = V.validate_rejection_reasons(
        rejected_customers,
        expected={"DUPLICATE_CUSTOMER_ID": 999, "INVALID_EMAIL": 30},
        name="rejection reason detection",
    )
    assert not result.passed, (
        "the rejection reason check passed even though the counts differ"
    )


def test_negative_detects_schema_drift(spark, silver_customers):
    """A changed schema must be reported."""
    renamed = silver_customers.withColumnRenamed("email", "email_address")

    result = V.validate_schema(
        renamed,
        expected_columns=[
            "customer_id", "first_name", "last_name", "email", "country",
            "registration_date", "campaign_id", "campaign_name", "channel",
            "budget", "_source_row_number", "_loaded_at",
        ],
        expected_types={"email": "string"},
        name="schema drift detection",
    )
    assert not result.passed, (
        "the schema check failed to notice a renamed column"
    )


def test_negative_detects_bad_date(spark, silver_customers):
    """A date outside the allowed window must be reported."""
    corrupted = silver_customers.withColumn(
        "registration_date", F.lit("1999-01-01").cast("date")
    )

    result = V.validate_date_format(corrupted, name="date range detection")
    assert not result.passed, (
        "the date check failed to notice a date outside the allowed window"
    )
