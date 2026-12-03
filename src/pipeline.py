"""
Marketing registrations ETL pipeline (Extract -> Transform -> Load).

This module is the single source of truth for the pipeline.  It is imported
by:

  * notebooks/02_etl_pipeline.py  - runs the pipeline on Databricks
  * tests/conftest.py             - runs the pipeline before the test suite
  * notebooks/03_etl_testing.py   - runs the test suite on Databricks

Design goals (deliberately simple - this is meant to be explained in an
interview):

  * One module, plain PySpark, no framework magic.
  * The same code runs locally (Spark + Delta on a laptop) and on Databricks.
  * Nothing is ever silently dropped.  Every row that is not promoted to
    Silver is written to the Silver rejection table with a reason, which
    makes source-to-target reconciliation plain arithmetic.

Layers
------
  bronze  raw CSV rows, everything stored as text, exactly as it arrived
  silver  cleaned, validated, de-duplicated and joined customer records
          + the rejection table holding every discarded row and why
  gold    small analytical tables used for reporting

Tables
------
  bronze.customers_raw           bronze.campaigns_raw
  silver.customers_clean         silver.campaigns_clean
  silver.customers_rejected
  gold.total_registrations       gold.registrations_by_country
  gold.registrations_by_campaign
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Table names
# ---------------------------------------------------------------------------

BRONZE_CUSTOMERS = "bronze.customers_raw"
BRONZE_CAMPAIGNS = "bronze.campaigns_raw"
SILVER_CUSTOMERS = "silver.customers_clean"
SILVER_CAMPAIGNS = "silver.campaigns_clean"
SILVER_REJECTED = "silver.customers_rejected"
GOLD_TOTAL = "gold.total_registrations"
GOLD_BY_COUNTRY = "gold.registrations_by_country"
GOLD_BY_CAMPAIGN = "gold.registrations_by_campaign"

ALL_TABLES = (
    BRONZE_CUSTOMERS,
    BRONZE_CAMPAIGNS,
    SILVER_CUSTOMERS,
    SILVER_CAMPAIGNS,
    SILVER_REJECTED,
    GOLD_TOTAL,
    GOLD_BY_COUNTRY,
    GOLD_BY_CAMPAIGN,
)

# ---------------------------------------------------------------------------
# Business rules
# ---------------------------------------------------------------------------

EMAIL_REGEX = r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"
DATE_REGEX = r"^\d{4}-\d{2}-\d{2}$"
DATE_FORMAT = "yyyy-MM-dd"

# A registration must fall inside this window to be considered valid.
VALID_DATE_MIN = "2020-01-01"
VALID_DATE_MAX = "2025-12-31"

# Placeholder used when a non-critical field is empty in the source file.
UNKNOWN = "UNKNOWN"

# Rejection reasons written to silver.customers_rejected.
REASON_MISSING_CUSTOMER_ID = "MISSING_CUSTOMER_ID"
REASON_MISSING_EMAIL = "MISSING_EMAIL"
REASON_INVALID_EMAIL = "INVALID_EMAIL"
REASON_MISSING_DATE = "MISSING_REGISTRATION_DATE"
REASON_INVALID_DATE = "INVALID_REGISTRATION_DATE"
REASON_MISSING_CAMPAIGN = "MISSING_CAMPAIGN_ID"
REASON_INVALID_CAMPAIGN = "INVALID_CAMPAIGN_ID"
REASON_DUPLICATE = "DUPLICATE_CUSTOMER_ID"

REJECTION_REASONS = (
    REASON_MISSING_CUSTOMER_ID,
    REASON_MISSING_EMAIL,
    REASON_INVALID_EMAIL,
    REASON_MISSING_DATE,
    REASON_INVALID_DATE,
    REASON_MISSING_CAMPAIGN,
    REASON_INVALID_CAMPAIGN,
    REASON_DUPLICATE,
)


def is_databricks() -> bool:
    """True when running inside a Databricks cluster (not locally)."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def project_root() -> str:
    """Absolute path of the project root (the folder that holds ``data/``)."""
    here = os.path.abspath(os.path.dirname(__file__))
    return os.path.dirname(here)


def data_dir() -> str:
    """Folder holding the source CSV files."""
    return os.environ.get("ETL_DATA_DIR", os.path.join(project_root(), "data"))


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------


def get_spark(app_name: str = "etl-marketing") -> SparkSession:
    """Return a SparkSession.

    On Databricks the session already exists, so we simply return it.
    Locally we build one with the Delta Lake extension enabled, because the
    local Spark distribution does not ship the Delta jars by itself.
    """
    if is_databricks():
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    root = project_root()
    warehouse = os.path.join(root, ".spark-warehouse")
    metastore = os.path.join(root, ".metastore")
    os.makedirs(warehouse, exist_ok=True)
    os.makedirs(metastore, exist_ok=True)

    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", warehouse)
        .config(
            "javax.jdo.option.ConnectionURL",
            "jdbc:derby:;databaseName=%s/metastore_db;create=true" % metastore,
        )
        .config(
            "spark.driver.extraJavaOptions",
            "-Dderby.system.home=%s -Djava.security.manager=allow" % metastore,
        )
        .config("spark.executor.extraJavaOptions", "-Djava.security.manager=allow")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # Invalid dates must become NULL (and be rejected) instead of raising an
    # exception, which is the default "EXCEPTION" behaviour in Spark 3.5.
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    return spark


def ensure_schemas(spark: SparkSession) -> None:
    """Create the bronze / silver / gold schemas if they do not exist yet."""
    for schema in ("bronze", "silver", "gold"):
        spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % schema)


def write_table(spark: SparkSession, df: DataFrame, table_name: str,
                mode: str = "overwrite") -> None:
    """Write a DataFrame to a Delta table, replacing its content."""
    df.write.format("delta").mode(mode).saveAsTable(table_name)


def read_table(spark: SparkSession, table_name: str) -> DataFrame:
    """Read a Delta table back as a DataFrame."""
    return spark.table(table_name)


# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------


def read_csv_source(spark: SparkSession, path: str) -> DataFrame:
    """Read a source CSV.

    Every column is read as a string on purpose: the Bronze layer stores the
    data exactly as it arrived, and the Transform stage decides the types.
    """
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .csv(path)
    )
    # _source_row_number records the position of the row in the file. It
    # makes "keep the first occurrence" of a customer id deterministic, and
    # it lets the test suite trace any row back to the CSV.
    #
    # The number is assigned by Spark when the file is read. A single CSV
    # file is always read in order, so the numbering matches the order of
    # the lines in the file.
    return df.withColumn("_source_row_number", F.monotonically_increasing_id())


def extract(spark: SparkSession, customers_path: str, campaigns_path: str) -> None:
    """Load both CSV files into the Bronze layer."""
    ensure_schemas(spark)

    customers = read_csv_source(spark, customers_path)
    campaigns = read_csv_source(spark, campaigns_path)

    write_table(spark, customers, BRONZE_CUSTOMERS)
    write_table(spark, campaigns, BRONZE_CAMPAIGNS)


# ---------------------------------------------------------------------------
# Transform - helpers
# ---------------------------------------------------------------------------


def _clean_text(column):
    """Trim the value and collapse internal whitespace runs into one space.

    Spark's own ``trim`` only removes spaces, so a regular expression is used
    to also handle tabs and newlines coming out of a messy CSV.
    """
    return F.regexp_replace(
        F.regexp_replace(column, r"\s+", " "), r"^\s+|\s+$", ""
    )


def _normalise(column):
    """Clean the text and convert it to Title Case (first letter of each word)."""
    return F.initcap(_clean_text(column))


def _lower(column):
    """Clean the text and convert it to lower case."""
    return F.lower(_clean_text(column))


def _upper(column):
    """Clean the text and convert it to UPPER CASE."""
    return F.upper(_clean_text(column))


def _is_valid_calendar_date(column):
    """Check that the text is a real calendar date in yyyy-MM-dd form.

    The check is done with plain arithmetic rather than by relying on
    Spark's date parser, because the parser throws an exception for some
    malformed values depending on the cluster's
    ``spark.sql.legacy.timeParserPolicy`` setting. Doing it here means the
    same code behaves identically on a laptop and on Databricks.
    """
    year = F.substring(column, 1, 4).cast("int")
    month = F.substring(column, 6, 2).cast("int")
    day = F.substring(column, 9, 2).cast("int")

    leap_year = ((year % 4 == 0) & (year % 100 != 0)) | (year % 400 == 0)
    days_in_month = (
        F.when(month.isin(1, 3, 5, 7, 8, 10, 12), F.lit(31))
        .when(month.isin(4, 6, 9, 11), F.lit(30))
        .when(month == 2, F.when(leap_year, F.lit(29)).otherwise(F.lit(28)))
        .otherwise(F.lit(0))
    )

    return (
        (year.isNotNull())
        & (month >= 1)
        & (month <= 12)
        & (day >= 1)
        & (day <= days_in_month)
    )


def _parse_date(column):
    """Parse a yyyy-MM-dd string into a date, or NULL when it is not valid."""
    cleaned = _clean_text(column)
    has_format = cleaned.rlike(DATE_REGEX)
    is_calendar_date = _is_valid_calendar_date(cleaned)

    parsed = F.when(
        has_format & is_calendar_date, F.to_date(cleaned, DATE_FORMAT)
    ).otherwise(F.lit(None).cast("date"))

    in_window = parsed.isNotNull() & (
        (parsed >= F.lit(VALID_DATE_MIN).cast("date"))
        & (parsed <= F.lit(VALID_DATE_MAX).cast("date"))
    )
    return F.when(in_window, parsed).otherwise(F.lit(None).cast("date"))


def _fill_default(column, default=UNKNOWN):
    """Replace NULL and empty strings with a placeholder."""
    return F.when(column.isNull() | (column == F.lit("")), F.lit(default)).otherwise(
        column
    )


def _is_missing(column):
    """True when the value is NULL or an empty string."""
    return column.isNull() | (column == F.lit(""))


# ---------------------------------------------------------------------------
# Transform
# ---------------------------------------------------------------------------


def transform_customers(bronze_customers: DataFrame) -> DataFrame:
    """Clean, validate and de-duplicate the customer records.

    Returns a DataFrame with one row per source record, holding either the
    cleaned values (valid rows) or a ``rejection_reason`` (invalid rows).
    Both outcomes are kept in one frame so the counts always reconcile.

    Rejection priority
    ------------------
    A row is rejected for the first rule it breaks, in this order:

      1. MISSING_CUSTOMER_ID     - no customer id
      2. DUPLICATE_CUSTOMER_ID   - the customer id was already seen
      3. MISSING_EMAIL            - no e-mail address
      4. INVALID_EMAIL            - the address is malformed
      5. MISSING_REGISTRATION_DATE - no registration date
      6. INVALID_REGISTRATION_DATE - the date cannot be used
      7. MISSING_CAMPAIGN_ID      - no campaign id

    A missing customer id is reported first, because without it the row
    cannot be identified or de-duplicated at all.  A duplicate is reported
    next, because a repeated row is redundant no matter what else is wrong
    with it.
    """
    df = bronze_customers

    # --- 1. clean and standardise ------------------------------------------
    df = df.withColumn("customer_id", _upper(F.col("customer_id")))
    df = df.withColumn("first_name", _normalise(F.col("first_name")))
    df = df.withColumn("last_name", _normalise(F.col("last_name")))
    df = df.withColumn("email", _lower(F.col("email")))
    df = df.withColumn("country", _normalise(F.col("country")))
    df = df.withColumn("campaign_id", _upper(F.col("campaign_id")))

    # The raw date text is kept so that "missing" and "invalid" can be told
    # apart: a missing date is empty, an invalid one is present but unusable.
    df = df.withColumn("_date_text", _clean_text(F.col("registration_date")))
    df = df.withColumn("registration_date", _parse_date(F.col("_date_text")))

    # --- 2. de-duplicate ----------------------------------------------------
    # A customer id must appear only once. The first occurrence in file
    # order is kept; later ones are rejected as duplicates. The window
    # function applies the rule inside Spark, so the pipeline never relies
    # on Python to decide which row survives.
    from pyspark.sql.window import Window

    ordered = Window.partitionBy("customer_id").orderBy(F.col("_source_row_number"))
    df = df.withColumn("_occurrence", F.row_number().over(ordered))

    # A row without a customer id cannot be a duplicate of anything, so
    # the de-duplication rule only applies to rows that have one.
    has_customer_id = ~_is_missing(F.col("customer_id"))
    df = df.withColumn(
        "rejection_reason",
        F.when(
            (F.col("_occurrence") > 1) & has_customer_id,
            F.lit(REASON_DUPLICATE),
        ).otherwise(F.lit(None).cast("string")),
    )

    # --- 3. validate --------------------------------------------------------
    customer_id_missing = _is_missing(F.col("customer_id"))
    email_missing = _is_missing(F.col("email"))
    email_invalid = ~F.col("email").rlike(EMAIL_REGEX)
    date_missing = _is_missing(F.col("_date_text"))
    date_invalid = ~date_missing & F.col("registration_date").isNull()
    campaign_missing = _is_missing(F.col("campaign_id"))

    df = df.withColumn(
        "rejection_reason",
        F.when(F.col("rejection_reason").isNotNull(), F.col("rejection_reason"))
        .when(customer_id_missing, F.lit(REASON_MISSING_CUSTOMER_ID))
        .when(email_missing, F.lit(REASON_MISSING_EMAIL))
        .when(email_invalid, F.lit(REASON_INVALID_EMAIL))
        .when(date_missing, F.lit(REASON_MISSING_DATE))
        .when(date_invalid, F.lit(REASON_INVALID_DATE))
        .when(campaign_missing, F.lit(REASON_MISSING_CAMPAIGN))
        .otherwise(F.lit(None).cast("string")),
    )

    return df.drop("_occurrence").drop("_date_text")


def transform_campaigns(bronze_campaigns: DataFrame) -> DataFrame:
    """Clean the campaign dimension and cast the budget to a number."""
    df = bronze_campaigns
    # The row number is dropped here so that joining the dimension onto the
    # customer table does not create an ambiguous column reference.
    df = df.drop("_source_row_number")
    df = df.withColumn("campaign_id", _upper(F.col("campaign_id")))
    df = df.withColumn("campaign_name", _normalise(F.col("campaign_name")))
    # The channel is only trimmed, not re-cased. The source dimension
    # already uses clean values such as "SMS" and "Social Media", and
    # title-casing them would turn "SMS" into "Sms".
    df = df.withColumn("channel", _clean_text(F.col("channel")))
    df = df.withColumn("budget", F.col("budget").cast("double"))
    return df


def build_silver(
    bronze_customers: DataFrame, bronze_campaigns: DataFrame
):
    """Produce the Silver customer table and the Silver rejection table.

    Returns ``(silver_customers, rejected_customers)``.

    Transformation rules applied here
    ---------------------------------
    * text fields are trimmed, internal whitespace is collapsed
    * names and country are converted to Title Case
    * e-mail addresses are lower-cased, campaign ids upper-cased
    * registration_date is parsed to a real date inside the allowed window
    * a customer id may appear only once; later occurrences are duplicates
    * rows failing a hard rule are rejected with a reason
    * optional attributes that are missing are filled with "UNKNOWN"
    """
    campaigns = transform_campaigns(bronze_campaigns)
    transformed = transform_customers(bronze_customers)

    # Join to the campaign dimension with a left join, so a customer with an
    # unknown campaign is still visible and can be rejected explicitly
    # instead of vanishing during the join.
    joined = transformed.join(campaigns, on="campaign_id", how="left").withColumn(
        "rejection_reason",
        F.when(
            F.col("rejection_reason").isNull() & F.col("campaign_name").isNull(),
            F.lit(REASON_INVALID_CAMPAIGN),
        ).otherwise(F.col("rejection_reason")),
    )

    rejected = joined.filter(F.col("rejection_reason").isNotNull())
    valid = joined.filter(F.col("rejection_reason").isNull())

    # Optional attributes that are missing are filled with a placeholder, so
    # the Silver table contains no NULLs at all.
    valid = valid.withColumn("first_name", _fill_default(F.col("first_name")))
    valid = valid.withColumn("last_name", _fill_default(F.col("last_name")))
    valid = valid.withColumn("country", _fill_default(F.col("country")))

    silver_columns = [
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
    ]
    rejected_columns = [
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "country",
        "registration_date",
        "campaign_id",
        "rejection_reason",
        "_source_row_number",
    ]

    return valid.select(*silver_columns), rejected.select(*rejected_columns)


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------


def _stamp(df: DataFrame, column: str = "_loaded_at") -> DataFrame:
    """Add the timestamp of the current pipeline run to every row.

    The freshness check uses this column to prove that the table really was
    rebuilt by the most recent run and is not stale data left over from an
    earlier one.
    """
    return df.withColumn(column, F.current_timestamp())


def load_silver(
    spark: SparkSession, silver_customers: DataFrame, rejected_customers: DataFrame
) -> None:
    """Write the Silver customer table and the Silver rejection table."""
    write_table(spark, _stamp(silver_customers), SILVER_CUSTOMERS)
    write_table(spark, _stamp(rejected_customers), SILVER_REJECTED)


def build_gold(silver_customers: DataFrame) -> dict:
    """Build the three Gold analytical tables.

    * total_registrations     - one row with the overall number of customers
    * registrations_by_country- one row per country
    * registrations_by_campaign - one row per marketing campaign
    """
    total = silver_customers.agg(
        F.count(F.lit(1)).alias("total_registrations")
    )

    by_country = (
        silver_customers.groupBy("country")
        .agg(F.count(F.lit(1)).alias("registration_count"))
        .orderBy("country")
    )

    by_campaign = (
        silver_customers.groupBy(
            "campaign_id", "campaign_name", "channel", "budget"
        )
        .agg(F.count(F.lit(1)).alias("registration_count"))
        .orderBy("campaign_id")
    )

    return {
        GOLD_TOTAL: total,
        GOLD_BY_COUNTRY: by_country,
        GOLD_BY_CAMPAIGN: by_campaign,
    }


def load_gold(spark: SparkSession, gold_tables: dict) -> None:
    """Write every Gold table."""
    for name, df in gold_tables.items():
        write_table(spark, _stamp(df), name)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def run_pipeline(spark: SparkSession, customers_path: str, campaigns_path: str) -> dict:
    """Run Extract -> Transform -> Load and return a summary of the run.

    The returned dictionary is what the notebook prints and what the test
    suite uses to report reconciliation figures.
    """
    # --- Extract -----------------------------------------------------------
    extract(spark, customers_path, campaigns_path)
    bronze_customers = read_table(spark, BRONZE_CUSTOMERS)
    bronze_campaigns = read_table(spark, BRONZE_CAMPAIGNS)

    # --- Transform ---------------------------------------------------------
    silver_customers, rejected_customers = build_silver(
        bronze_customers, bronze_campaigns
    )
    campaigns_clean = transform_campaigns(bronze_campaigns)

    # --- Load --------------------------------------------------------------
    load_silver(spark, silver_customers, rejected_customers)
    write_table(spark, _stamp(campaigns_clean.select(
        "campaign_id", "campaign_name", "channel", "budget"
    )), SILVER_CAMPAIGNS)

    gold_tables = build_gold(silver_customers)
    load_gold(spark, gold_tables)

    source_rows = bronze_customers.count()
    silver_rows = silver_customers.count()
    rejected_rows = rejected_customers.count()

    return {
        "source_rows": source_rows,
        "silver_rows": silver_rows,
        "rejected_rows": rejected_rows,
        "reconciled": source_rows == silver_rows + rejected_rows,
        "run_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    """Run the pipeline from the command line: ``python src/pipeline.py``."""
    spark = get_spark()
    try:
        root = project_root()
        customers_path = os.path.join(data_dir(), "customers.csv")
        campaigns_path = os.path.join(data_dir(), "campaigns.csv")
        print("Source customers : %s" % customers_path)
        print("Source campaigns : %s" % campaigns_path)

        summary = run_pipeline(spark, customers_path, campaigns_path)

        print("")
        print("Pipeline summary")
        print("----------------")
        print("Source rows    : %d" % summary["source_rows"])
        print("Silver rows    : %d" % summary["silver_rows"])
        print("Rejected rows  : %d" % summary["rejected_rows"])
        print("Reconciled     : %s" % summary["reconciled"])

        rejected = read_table(spark, SILVER_REJECTED)
        print("")
        print("Rejection reasons")
        (
            rejected.groupBy("rejection_reason")
            .count()
            .orderBy("rejection_reason")
            .show(truncate=False)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
