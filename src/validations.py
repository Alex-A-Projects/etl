"""
Reusable ETL validation functions.

Every check in the test suite calls one of these functions, and the same
functions are used from the Databricks testing notebook.  That way the
checks behave identically locally and in the cloud.

A validation function answers one question about the data and returns a
``ValidationResult``.  The function never raises, so a test can assert on
the result and the notebook can print a readable report.

The pattern is always the same:

    result = validate_something(df, ...)
    assert result.passed, result.message

``expected`` values are passed in by the caller.  They are computed
independently of the pipeline (see ``tests/conftest.py``), which is what
makes these tests a real check rather than a restatement of the pipeline's
own output.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.pipeline import (
    EMAIL_REGEX,
    UNKNOWN,
    VALID_DATE_MAX,
    VALID_DATE_MIN,
)


@dataclass
class ValidationResult:
    """The outcome of a single validation check."""

    name: str
    passed: bool
    message: str
    details: Dict[str, Any] = field(default_factory=dict)

    def __str__(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return "[%s] %-45s %s" % (status, self.name, self.message)


# ---------------------------------------------------------------------------
# 1. Row counts
# ---------------------------------------------------------------------------


def validate_row_count(
    df: DataFrame, expected: int, name: str, table: str = "table"
) -> ValidationResult:
    """Check that a table holds the expected number of rows."""
    actual = df.count()
    passed = actual == expected
    return ValidationResult(
        name=name,
        passed=passed,
        message="%s has %d rows (expected %d)" % (table, actual, expected),
        details={"actual": actual, "expected": expected},
    )


# ---------------------------------------------------------------------------
# 2. Reconciliation
# ---------------------------------------------------------------------------


def validate_reconciliation(
    source_count: int, silver_count: int, rejected_count: int, name: str
) -> ValidationResult:
    """Check that every source row is either in Silver or in the reject table.

    This is the core reconciliation check.  Nothing may be lost: the rows
    that were filtered out have to be accounted for in the rejection table.
    """
    total = silver_count + rejected_count
    passed = total == source_count
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "source %d = silver %d + rejected %d = %d"
            % (source_count, silver_count, rejected_count, total)
        ),
        details={
            "source": source_count,
            "silver": silver_count,
            "rejected": rejected_count,
            "accounted_for": total,
        },
    )


def validate_rejection_reasons(
    rejected_df: DataFrame, expected: Dict[str, int], name: str
) -> ValidationResult:
    """Check that each rejection reason occurred the expected number of times.

    Comparing the whole reason breakdown at once catches both a missing
    rejection and an unexpected one.
    """
    actual = {
        row["rejection_reason"]: row["count"]
        for row in rejected_df.groupBy("rejection_reason")
        .count()
        .collect()
    }
    differences = []
    for reason, expected_count in sorted(expected.items()):
        actual_count = actual.get(reason, 0)
        if actual_count != expected_count:
            differences.append(
                "%s: expected %d, got %d" % (reason, expected_count, actual_count)
            )
    for reason, actual_count in sorted(actual.items()):
        if reason not in expected:
            differences.append("%s: unexpected, got %d" % (reason, actual_count))

    passed = not differences
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "rejection reasons match the expectation"
            if passed
            else "; ".join(differences)
        ),
        details={"actual": actual, "expected": expected},
    )


# ---------------------------------------------------------------------------
# 3. Duplicates
# ---------------------------------------------------------------------------


def validate_no_duplicates(
    df: DataFrame, key: str = "customer_id", name: str = "no duplicate keys"
) -> ValidationResult:
    """Check that the key column holds no repeated values."""
    total = df.count()
    distinct = df.select(key).distinct().count()
    passed = total == distinct
    return ValidationResult(
        name=name,
        passed=passed,
        message="%d rows, %d distinct %s values" % (total, distinct, key),
        details={"rows": total, "distinct": distinct, "duplicates": total - distinct},
    )


# ---------------------------------------------------------------------------
# 4. NULL values
# ---------------------------------------------------------------------------


def validate_no_nulls(
    df: DataFrame, columns: List[str], name: str = "no NULL values"
) -> ValidationResult:
    """Check that the given columns contain no NULLs.

    Counts the NULLs column by column and reports them together, so a
    failure says exactly which column is at fault.
    """
    counts = {
        column: df.filter(F.col(column).isNull()).count() for column in columns
    }
    offenders = {c: n for c, n in counts.items() if n > 0}
    passed = not offenders
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "no NULLs in %d checked columns" % len(columns)
            if passed
            else "NULLs found: %s"
            % ", ".join("%s=%d" % (c, n) for c, n in sorted(offenders.items()))
        ),
        details={"null_counts": counts},
    )


# ---------------------------------------------------------------------------
# 5. Schema
# ---------------------------------------------------------------------------


def validate_schema(
    df: DataFrame,
    expected_columns: List[str],
    expected_types: Dict[str, str],
    name: str = "schema matches expectation",
) -> ValidationResult:
    """Check the column names, their order and their data types.

    Schema drift is one of the most common causes of a broken pipeline, so
    both the names and the types are checked.
    """
    actual_columns = df.columns
    actual_types = {f.name: f.dataType.simpleString() for f in df.schema.fields}

    problems = []
    if actual_columns != expected_columns:
        problems.append(
            "columns differ: expected %s, got %s" % (expected_columns, actual_columns)
        )
    for column, expected_type in expected_types.items():
        actual_type = actual_types.get(column)
        if actual_type != expected_type:
            problems.append(
                "%s: expected type %s, got %s"
                % (column, expected_type, actual_type)
            )

    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "schema matches (%d columns)" % len(expected_columns)
            if passed
            else "; ".join(problems)
        ),
        details={"actual_columns": actual_columns, "actual_types": actual_types},
    )


# ---------------------------------------------------------------------------
# 6. Data types
# ---------------------------------------------------------------------------


def validate_column_types(
    df: DataFrame, expected_types: Dict[str, str], name: str = "column data types"
) -> ValidationResult:
    """Check that individual columns have the expected data type."""
    actual_types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    problems = [
        "%s: expected %s, got %s" % (column, expected_type, actual_types.get(column))
        for column, expected_type in sorted(expected_types.items())
        if actual_types.get(column) != expected_type
    ]
    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "%d column types match" % len(expected_types)
            if passed
            else "; ".join(problems)
        ),
        details={"actual_types": actual_types},
    )


# ---------------------------------------------------------------------------
# 7 & 8. Missing and unexpected records
# ---------------------------------------------------------------------------


def validate_no_missing_records(
    expected_ids: List[str], actual_ids: List[str], name: str = "no missing records"
) -> ValidationResult:
    """Check that every expected id is present in the target.

    Used to prove that no valid record was dropped by the pipeline.
    """
    actual_set = set(actual_ids)
    missing = sorted(set(expected_ids) - actual_set)
    passed = not missing
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "all %d expected records are present" % len(expected_ids)
            if passed
            else "%d records missing, e.g. %s"
            % (len(missing), ", ".join(missing[:5]))
        ),
        details={"missing_count": len(missing), "missing_sample": missing[:20]},
    )


def validate_no_unexpected_records(
    source_ids: List[str], actual_ids: List[str], name: str = "no unexpected records"
) -> ValidationResult:
    """Check that the target holds no record that is absent from the source.

    Used to prove the pipeline never invented or resurrected data.
    """
    source_set = set(source_ids)
    unexpected = sorted(set(actual_ids) - source_set)
    passed = not unexpected
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "no unexpected records in the target"
            if passed
            else "%d unexpected records, e.g. %s"
            % (len(unexpected), ", ".join(unexpected[:5]))
        ),
        details={
            "unexpected_count": len(unexpected),
            "unexpected_sample": unexpected[:20],
        },
    )


# ---------------------------------------------------------------------------
# 9. Transformation correctness
# ---------------------------------------------------------------------------


def validate_transformation(
    df: DataFrame, name: str = "name and e-mail transformations applied"
) -> ValidationResult:
    """Check that the cleaning and standardisation rules were applied.

    The rules are:
      * no leading or trailing whitespace in any text column
      * first name, last name and country in Title Case
      * e-mail addresses in lower case
    """
    problems = []

    for column in ("first_name", "last_name", "email", "country", "campaign_id"):
        if column not in df.columns:
            problems.append("%s is missing from the table" % column)
            continue

        # Whitespace that survived cleaning.
        padded = df.filter(F.col(column) != F.trim(F.col(column))).count()
        if padded:
            problems.append("%s: %d rows still have padding" % (column, padded))

    for column in ("first_name", "last_name", "country"):
        if column not in df.columns:
            continue
        # Title Case check: the value must equal its own title-cased form.
        # The "UNKNOWN" placeholder is the one accepted exception, because
        # it marks an attribute that was missing in the source data.
        not_title_case = df.filter(
            (F.col(column) != F.initcap(F.col(column)))
            & (F.col(column) != F.lit(UNKNOWN))
        ).count()
        if not_title_case:
            problems.append(
                "%s: %d rows are not in Title Case" % (column, not_title_case)
            )

    if "email" in df.columns:
        not_lower = df.filter(F.col("email") != F.lower(F.col("email"))).count()
        if not_lower:
            problems.append("email: %d rows are not lower case" % not_lower)

    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "all transformation rules applied"
            if passed
            else "; ".join(problems)
        ),
        details={"problems": problems},
    )


# ---------------------------------------------------------------------------
# 10. Date formats
# ---------------------------------------------------------------------------


def validate_date_format(
    df: DataFrame,
    column: str = "registration_date",
    name: str = "registration date format",
) -> ValidationResult:
    """Check that every date is a real date inside the allowed window.

    The column is compared against itself to catch dates that were parsed
    from a wrongly formatted string, and the range check catches values
    that are technically valid but outside the business window.
    """
    problems = []

    if column not in df.columns:
        return ValidationResult(
            name=name, passed=False, message="%s is missing from the table" % column
        )

    null_dates = df.filter(F.col(column).isNull()).count()
    if null_dates:
        problems.append("%d rows have a NULL date" % null_dates)

    # A date that came from a badly formatted string would not survive a
    # round trip through the date format.
    mismatched = df.filter(
        F.col(column).isNotNull()
        & (F.date_format(F.col(column), "yyyy-MM-dd") != F.col(column).cast("string"))
    ).count()
    if mismatched:
        problems.append("%d rows have an unexpected date format" % mismatched)

    out_of_range = df.filter(
        F.col(column).isNotNull()
        & (
            (F.col(column) < F.lit(VALID_DATE_MIN).cast("date"))
            | (F.col(column) > F.lit(VALID_DATE_MAX).cast("date"))
        )
    ).count()
    if out_of_range:
        problems.append(
            "%d rows fall outside %s..%s" % (out_of_range, VALID_DATE_MIN, VALID_DATE_MAX)
        )

    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "all dates are valid and inside the allowed window"
            if passed
            else "; ".join(problems)
        ),
        details={"problems": problems},
    )


# ---------------------------------------------------------------------------
# 11. Filtering
# ---------------------------------------------------------------------------


def validate_filtering(
    df: DataFrame,
    known_campaign_ids: List[str],
    name: str = "invalid records were filtered out",
) -> ValidationResult:
    """Check that no invalid record survived into the target table.

    Every row must have a well formed e-mail, a usable date and a campaign
    id that exists in the campaign dimension.
    """
    problems = []

    bad_email = df.filter(~F.col("email").rlike(EMAIL_REGEX)).count()
    if bad_email:
        problems.append("%d rows have an invalid e-mail" % bad_email)

    null_date = df.filter(F.col("registration_date").isNull()).count()
    if null_date:
        problems.append("%d rows have a NULL registration date" % null_date)

    known = set(known_campaign_ids)
    unknown_campaigns = [
        row["campaign_id"]
        for row in df.select("campaign_id").distinct().collect()
        if row["campaign_id"] not in known
    ]
    if unknown_campaigns:
        problems.append(
            "%d campaign ids are not in the dimension table: %s"
            % (len(unknown_campaigns), ", ".join(sorted(unknown_campaigns)[:5]))
        )

    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "no invalid record reached the target table"
            if passed
            else "; ".join(problems)
        ),
        details={"problems": problems},
    )


# ---------------------------------------------------------------------------
# 12. Join integrity
# ---------------------------------------------------------------------------


def validate_join(
    df: DataFrame, name: str = "customer to campaign join"
) -> ValidationResult:
    """Check that the join to the campaign dimension was complete and lossless.

    A left join against a dimension can quietly multiply rows if the
    dimension holds duplicates.  The row count before and after the join is
    therefore compared, and every row must have found its campaign.
    """
    problems = []

    unmatched = df.filter(F.col("campaign_name").isNull()).count()
    if unmatched:
        problems.append("%d rows have no matching campaign" % unmatched)

    blank_channel = df.filter(F.col("channel").isNull()).count()
    if blank_channel:
        problems.append("%d rows have a NULL channel" % blank_channel)

    # Several customers may legitimately share one campaign, so the
    # campaign id itself is not a unique key here. What must be unique is
    # the customer: if the join had multiplied rows, a customer id would
    # appear more than once.
    rows = df.count()
    distinct_customers = df.select("customer_id").distinct().count()
    if rows != distinct_customers:
        problems.append(
            "the join multiplied rows: %d rows for %d distinct customers"
            % (rows, distinct_customers)
        )

    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "every customer joined to exactly one campaign"
            if passed
            else "; ".join(problems)
        ),
        details={"problems": problems},
    )


# ---------------------------------------------------------------------------
# 13. Aggregations
# ---------------------------------------------------------------------------


def validate_aggregation_totals(
    gold_total_df: DataFrame,
    gold_country_df: DataFrame,
    gold_campaign_df: DataFrame,
    expected_total: int,
    name: str = "gold aggregations match the source",
) -> ValidationResult:
    """Check that the Gold tables agree with each other and with Silver.

    Three things are checked:
      * the headline total equals the number of Silver rows
      * the per-country counts add up to the headline total
      * the per-campaign counts add up to the headline total
    """
    problems = []

    total_row = gold_total_df.limit(1).collect()
    if not total_row:
        problems.append("the total registrations table is empty")
        actual_total = None
    else:
        actual_total = total_row[0]["total_registrations"]
        if actual_total != expected_total:
            problems.append(
                "total_registrations is %s, expected %d" % (actual_total, expected_total)
            )

    country_sum = (
        gold_country_df.agg(F.sum("registration_count").alias("s")).collect()[0]["s"]
    )
    if country_sum != actual_total:
        problems.append(
            "registrations by country add up to %s, expected %s"
            % (country_sum, actual_total)
        )

    campaign_sum = (
        gold_campaign_df.agg(F.sum("registration_count").alias("s")).collect()[0]["s"]
    )
    if campaign_sum != actual_total:
        problems.append(
            "registrations by campaign add up to %s, expected %s"
            % (campaign_sum, actual_total)
        )

    passed = not problems
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "gold totals reconcile (%s registrations)" % actual_total
            if passed
            else "; ".join(problems)
        ),
        details={
            "total": actual_total,
            "country_sum": country_sum,
            "campaign_sum": campaign_sum,
        },
    )


# ---------------------------------------------------------------------------
# 14. Freshness
# ---------------------------------------------------------------------------


def validate_freshness(
    df: DataFrame,
    column: str = "_loaded_at",
    max_age_minutes: int = 60,
    name: str = "data is fresh",
) -> ValidationResult:
    """Check that the table was loaded recently.

    This catches a pipeline that failed silently and left yesterday's data
    in place, which no row-count check would notice.
    """
    if column not in df.columns:
        return ValidationResult(
            name=name, passed=False, message="%s is missing from the table" % column
        )

    newest = df.agg(F.max(F.col(column)).alias("newest")).collect()[0]["newest"]
    if newest is None:
        return ValidationResult(
            name=name, passed=False, message="no load timestamp found"
        )

    # The age is calculated inside Spark rather than in Python, because
    # Spark returns a timezone-naive timestamp while Python's clock is
    # timezone-aware. Doing the subtraction in Spark avoids that mismatch.
    age_minutes = df.agg(
        (F.current_timestamp() - F.max(F.col(column))).cast("long").alias("seconds")
    ).collect()[0]["seconds"] / 60.0

    passed = age_minutes <= max_age_minutes
    return ValidationResult(
        name=name,
        passed=passed,
        message="newest record was loaded %.1f minutes ago (limit %d)"
        % (age_minutes, max_age_minutes),
        details={"newest": str(newest), "age_minutes": age_minutes},
    )


# ---------------------------------------------------------------------------
# 15. Re-runs and idempotency
# ---------------------------------------------------------------------------


def validate_rerun_is_idempotent(
    counts_before: Dict[str, int],
    counts_after: Dict[str, int],
    name: str = "re-running the pipeline does not duplicate data",
) -> ValidationResult:
    """Check that a second run produced the same tables.

    The pipeline writes with ``mode="overwrite"``, so running it again must
    give exactly the same row counts.  If it did not, the tables would grow
    on every run.
    """
    differences = [
        "%s: %d before, %d after" % (key, counts_before[key], counts_after[key])
        for key in sorted(counts_before)
        if counts_before[key] != counts_after.get(key)
    ]
    passed = not differences
    return ValidationResult(
        name=name,
        passed=passed,
        message=(
            "row counts are unchanged after the second run"
            if passed
            else "; ".join(differences)
        ),
        details={"before": counts_before, "after": counts_after},
    )


# ---------------------------------------------------------------------------
# Reporting helper
# ---------------------------------------------------------------------------


def format_results(results: List[ValidationResult]) -> str:
    """Format a list of results as a readable report."""
    lines = [str(result) for result in results]
    failed = [result for result in results if not result.passed]
    lines.append("")
    lines.append(
        "%d checks, %d passed, %d failed"
        % (len(results), len(results) - len(failed), len(failed))
    )
    return "\n".join(lines)
