"""
Pytest fixtures for the ETL test suite.

The most important thing in this file is ``expected_counts``.  The expected
numbers are calculated in plain Python straight from the source CSV files,
using the documented transformation rules, and *not* by calling the
pipeline.  That is what makes these tests a genuine check of the pipeline
rather than a restatement of whatever the pipeline happened to produce.

The rules applied by the reference implementation are the ones in
``docs/data_mapping.md``:

  * text is trimmed and internal whitespace is collapsed
  * names and country are Title Cased, e-mail is lower-cased
  * a customer id may appear only once; the first occurrence is kept
  * e-mail, registration date and campaign id must be present and valid
  * missing optional attributes are filled with "UNKNOWN"
"""

import csv
import os
import re
import sys
from datetime import date

import pytest

# Make the project importable as a package (src.pipeline, src.validations).
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.pipeline import (  # noqa: E402
    BRONZE_CAMPAIGNS,
    BRONZE_CUSTOMERS,
    EMAIL_REGEX,
    DATE_REGEX,
    GOLD_BY_CAMPAIGN,
    GOLD_BY_COUNTRY,
    GOLD_TOTAL,
    SILVER_CAMPAIGNS,
    SILVER_CUSTOMERS,
    SILVER_REJECTED,
    VALID_DATE_MAX,
    VALID_DATE_MIN,
    data_dir,
    get_spark,
    run_pipeline,
)

EMAIL_RE = re.compile(EMAIL_REGEX)
DATE_RE = re.compile(DATE_REGEX)
MIN_DATE = date(
    int(VALID_DATE_MIN[0:4]), int(VALID_DATE_MIN[5:7]), int(VALID_DATE_MIN[8:10])
)
MAX_DATE = date(
    int(VALID_DATE_MAX[0:4]), int(VALID_DATE_MAX[5:7]), int(VALID_DATE_MAX[8:10])
)


# ---------------------------------------------------------------------------
# Reference implementation (pure Python, no Spark)
# ---------------------------------------------------------------------------


def _clean(value):
    """Trim the value and collapse internal whitespace."""
    return " ".join((value or "").split())


def _title(value):
    """Title Case, matching Spark's initcap."""
    cleaned = _clean(value)
    if not cleaned:
        return ""
    return " ".join(word[:1].upper() + word[1:].lower() for word in cleaned.split(" "))


def _is_valid_date(value):
    """True when the text is a real calendar date inside the allowed window."""
    cleaned = _clean(value)
    if not DATE_RE.match(cleaned):
        return False
    try:
        parsed = date(
            int(cleaned[0:4]), int(cleaned[5:7]), int(cleaned[8:10])
        )
    except ValueError:
        return False
    return MIN_DATE <= parsed <= MAX_DATE


def read_source_csv(name):
    """Read one source CSV file into a list of dictionaries."""
    path = os.path.join(data_dir(), name)
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def compute_expected_counts():
    """Calculate the expected pipeline outcome directly from the CSV files.

    Returns a dictionary of expected values used by the test suite.  The
    logic here is a deliberate, independent re-implementation of the
    transformation rules.
    """
    customers = read_source_csv("customers.csv")
    campaigns = read_source_csv("campaigns.csv")

    known_campaigns = {_clean(c["campaign_id"]).upper() for c in campaigns}

    seen_customer_ids = set()
    kept_ids = []
    rejected_reasons = {}

    for row in customers:
        customer_id = _clean(row["customer_id"]).upper()
        email = _clean(row["email"]).lower()
        date_text = _clean(row["registration_date"])
        campaign_id = _clean(row["campaign_id"]).upper()

        reason = None
        if not customer_id:
            reason = "MISSING_CUSTOMER_ID"
        elif customer_id in seen_customer_ids:
            reason = "DUPLICATE_CUSTOMER_ID"
        elif not email:
            reason = "MISSING_EMAIL"
        elif not EMAIL_RE.match(email):
            reason = "INVALID_EMAIL"
        elif not date_text:
            reason = "MISSING_REGISTRATION_DATE"
        elif not _is_valid_date(date_text):
            reason = "INVALID_REGISTRATION_DATE"
        elif not campaign_id:
            reason = "MISSING_CAMPAIGN_ID"
        elif campaign_id not in known_campaigns:
            reason = "INVALID_CAMPAIGN_ID"

        if customer_id:
            seen_customer_ids.add(customer_id)

        if reason is None:
            kept_ids.append(customer_id)
        else:
            rejected_reasons[reason] = rejected_reasons.get(reason, 0) + 1

    return {
        "source_rows": len(customers),
        "silver_rows": len(kept_ids),
        "rejected_rows": sum(rejected_reasons.values()),
        "kept_customer_ids": kept_ids,
        "rejected_reasons": rejected_reasons,
        "campaign_ids": sorted(known_campaigns),
        "campaign_count": len(campaigns),
    }


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def spark():
    """A SparkSession for the whole test session.

    On Databricks the cluster session is reused; locally a session is
    created with the Delta Lake extension enabled.
    """
    session = get_spark()
    session.sparkContext.setLogLevel("WARN")
    yield session
    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
        session.stop()


@pytest.fixture(scope="session")
def pipeline(spark):
    """Run the ETL pipeline once and return the summary.

    Every test reads the tables this fixture produced, so the suite always
    validates the output of a real pipeline run.
    """
    root = os.path.dirname(data_dir())
    customers_path = os.path.join(data_dir(), "customers.csv")
    campaigns_path = os.path.join(data_dir(), "campaigns.csv")
    summary = run_pipeline(spark, customers_path, campaigns_path)
    return summary


@pytest.fixture(scope="session")
def expected():
    """The expected outcome, calculated independently from the source CSV."""
    return compute_expected_counts()


@pytest.fixture(scope="session")
def bronze_customers(spark, pipeline):
    """The Bronze customer table."""
    return spark.table(BRONZE_CUSTOMERS)


@pytest.fixture(scope="session")
def bronze_campaigns(spark, pipeline):
    """The Bronze campaign table."""
    return spark.table(BRONZE_CAMPAIGNS)


@pytest.fixture(scope="session")
def silver_customers(spark, pipeline):
    """The Silver customer table."""
    return spark.table(SILVER_CUSTOMERS)


@pytest.fixture(scope="session")
def silver_campaigns(spark, pipeline):
    """The Silver campaign dimension table."""
    return spark.table(SILVER_CAMPAIGNS)


@pytest.fixture(scope="session")
def rejected_customers(spark, pipeline):
    """The Silver rejection table."""
    return spark.table(SILVER_REJECTED)


@pytest.fixture(scope="session")
def gold_total(spark, pipeline):
    """The Gold table with the headline total."""
    return spark.table(GOLD_TOTAL)


@pytest.fixture(scope="session")
def gold_by_country(spark, pipeline):
    """The Gold table with registrations per country."""
    return spark.table(GOLD_BY_COUNTRY)


@pytest.fixture(scope="session")
def gold_by_campaign(spark, pipeline):
    """The Gold table with registrations per campaign."""
    return spark.table(GOLD_BY_CAMPAIGN)


@pytest.fixture(scope="session")
def silver_customer_ids(silver_customers):
    """The customer ids present in the Silver table."""
    return [row["customer_id"] for row in silver_customers
            .select("customer_id").collect()]


@pytest.fixture(scope="session")
def bronze_customer_ids(bronze_customers):
    """The customer ids present in the Bronze table."""
    return [row["customer_id"] for row in bronze_customers
            .select("customer_id").collect()]


@pytest.fixture(scope="session")
def table_counts(spark, pipeline):
    """Row counts of every table the pipeline produced."""
    return {
        BRONZE_CUSTOMERS: spark.table(BRONZE_CUSTOMERS).count(),
        BRONZE_CAMPAIGNS: spark.table(BRONZE_CAMPAIGNS).count(),
        SILVER_CUSTOMERS: spark.table(SILVER_CUSTOMERS).count(),
        SILVER_CAMPAIGNS: spark.table(SILVER_CAMPAIGNS).count(),
        SILVER_REJECTED: spark.table(SILVER_REJECTED).count(),
        GOLD_TOTAL: spark.table(GOLD_TOTAL).count(),
        GOLD_BY_COUNTRY: spark.table(GOLD_BY_COUNTRY).count(),
        GOLD_BY_CAMPAIGN: spark.table(GOLD_BY_CAMPAIGN).count(),
    }
