-- ===========================================================================
-- Validation queries for the marketing registrations ETL pipeline.
--
-- These are the same checks as the automated test suite, written as plain
-- SQL.  They are useful when investigating a failure by hand, or when a
-- stakeholder wants to see the numbers without running the test suite.
--
-- Run them in a Databricks notebook with:
--     %sql
--     <paste a query>
--
-- Every query returns a single row.  A healthy pipeline returns the
-- "expected" value in every case.
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- 1. Source record count
-- ---------------------------------------------------------------------------
-- How many rows did we read?  The answer must match the row count of
-- data/customers.csv (1,000 rows, not counting the header).

SELECT COUNT(*) AS source_rows
FROM bronze.customers_raw;


-- ---------------------------------------------------------------------------
-- 2. Source to target reconciliation
-- ---------------------------------------------------------------------------
-- The central reconciliation.  unaccounted_rows must be 0: every row that
-- entered the pipeline either reached Silver or was rejected with a
-- reason.  Nothing may quietly disappear.

SELECT
    (SELECT COUNT(*) FROM bronze.customers_raw)  AS source_rows,
    (SELECT COUNT(*) FROM silver.customers_clean) AS silver_rows,
    (SELECT COUNT(*) FROM silver.customers_rejected) AS rejected_rows,
    (SELECT COUNT(*) FROM bronze.customers_raw)
      - (SELECT COUNT(*) FROM silver.customers_clean)
      - (SELECT COUNT(*) FROM silver.customers_rejected) AS unaccounted_rows;


-- ---------------------------------------------------------------------------
-- 3. Duplicate detection
-- ---------------------------------------------------------------------------
-- duplicates must be 0 in Silver, and every removed duplicate must be
-- present in the rejection table with the reason DUPLICATE_CUSTOMER_ID.

SELECT
    COUNT(*) AS rows_in_silver,
    COUNT(DISTINCT customer_id) AS distinct_customer_ids,
    COUNT(*) - COUNT(DISTINCT customer_id) AS duplicates
FROM silver.customers_clean;

SELECT rejection_reason, COUNT(*) AS records
FROM silver.customers_rejected
GROUP BY rejection_reason
ORDER BY rejection_reason;


-- ---------------------------------------------------------------------------
-- 4. NULL value validation
-- ---------------------------------------------------------------------------
-- Every column must be fully populated.  Missing optional attributes were
-- filled with "UNKNOWN" by the pipeline, so a NULL here means the fill
-- rule was not applied.

SELECT
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)      AS null_customer_id,
    SUM(CASE WHEN first_name IS NULL THEN 1 ELSE 0 END)       AS null_first_name,
    SUM(CASE WHEN last_name IS NULL THEN 1 ELSE 0 END)        AS null_last_name,
    SUM(CASE WHEN email IS NULL THEN 1 ELSE 0 END)            AS null_email,
    SUM(CASE WHEN country IS NULL THEN 1 ELSE 0 END)          AS null_country,
    SUM(CASE WHEN registration_date IS NULL THEN 1 ELSE 0 END) AS null_registration_date,
    SUM(CASE WHEN campaign_id IS NULL THEN 1 ELSE 0 END)      AS null_campaign_id,
    SUM(CASE WHEN campaign_name IS NULL THEN 1 ELSE 0 END)    AS null_campaign_name,
    SUM(CASE WHEN channel IS NULL THEN 1 ELSE 0 END)          AS null_channel,
    SUM(CASE WHEN budget IS NULL THEN 1 ELSE 0 END)           AS null_budget
FROM silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 5 & 6. Schema and data type validation
-- ---------------------------------------------------------------------------
-- Shows the schema of the Silver table, which is compared against the
-- expected schema in the test suite.

DESCRIBE silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 7. Missing record detection
-- ---------------------------------------------------------------------------
-- Counts how many source customer ids are absent from Silver.  The number
-- is expected to be non-zero, because invalid records are rejected on
-- purpose.  What matters is that each missing id is in the rejection table,
-- which the query below checks.

SELECT COUNT(*) AS source_ids_missing_from_silver
FROM (
    SELECT DISTINCT customer_id FROM bronze.customers_raw
    EXCEPT
    SELECT DISTINCT customer_id FROM silver.customers_clean
);

-- Every missing id must be explained by a rejection.
SELECT COUNT(*) AS unexplained_missing_ids
FROM (
    SELECT DISTINCT customer_id FROM bronze.customers_raw
    EXCEPT
    SELECT DISTINCT customer_id FROM silver.customers_clean
) missing
LEFT ANTI JOIN silver.customers_rejected rejected
    ON missing.customer_id = rejected.customer_id;


-- ---------------------------------------------------------------------------
-- 8. Unexpected target record detection
-- ---------------------------------------------------------------------------
-- Records in Silver that do not exist in the source.  Must be 0: the
-- pipeline must never invent data.

SELECT COUNT(*) AS unexpected_records
FROM (
    SELECT DISTINCT customer_id FROM silver.customers_clean
    EXCEPT
    SELECT DISTINCT customer_id FROM bronze.customers_raw
);


-- ---------------------------------------------------------------------------
-- 9. Name and e-mail transformation validation
-- ---------------------------------------------------------------------------
-- Confirms the cleaning rules: no padding left, names in Title Case,
-- e-mail addresses in lower case.  All three counts must be 0.

SELECT
    SUM(CASE WHEN first_name <> TRIM(first_name) THEN 1 ELSE 0 END) AS padded_first_name,
    SUM(CASE WHEN last_name  <> TRIM(last_name)  THEN 1 ELSE 0 END) AS padded_last_name,
    SUM(CASE WHEN email      <> TRIM(email)      THEN 1 ELSE 0 END) AS padded_email,
    SUM(CASE WHEN country    <> TRIM(country)    THEN 1 ELSE 0 END) AS padded_country,
    SUM(CASE WHEN first_name <> INITCAP(first_name) AND first_name <> 'UNKNOWN' THEN 1 ELSE 0 END) AS not_title_case_first_name,
    SUM(CASE WHEN last_name  <> INITCAP(last_name)  AND last_name  <> 'UNKNOWN' THEN 1 ELSE 0 END) AS not_title_case_last_name,
    SUM(CASE WHEN country    <> INITCAP(country)    AND country    <> 'UNKNOWN' THEN 1 ELSE 0 END) AS not_title_case_country,
    SUM(CASE WHEN email      <> LOWER(email)        THEN 1 ELSE 0 END) AS not_lower_case_email
FROM silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 10. Date format validation
-- ---------------------------------------------------------------------------
-- Checks that every date is a real date and that it falls inside the
-- allowed window (2020-01-01 .. 2025-12-31).

SELECT
    SUM(CASE WHEN registration_date IS NULL THEN 1 ELSE 0 END) AS null_dates,
    SUM(CASE WHEN registration_date < DATE '2020-01-01' THEN 1 ELSE 0 END) AS too_early,
    SUM(CASE WHEN registration_date > DATE '2025-12-31' THEN 1 ELSE 0 END) AS too_late,
    MIN(registration_date) AS earliest,
    MAX(registration_date) AS latest
FROM silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 11. Data filtering validation
-- ---------------------------------------------------------------------------
-- No invalid record may have reached Silver.  All three counts must be 0.

SELECT
    SUM(CASE WHEN email NOT RLIKE '^[A-Za-z0-9._%+\\-]+@[A-Za-z0-9.\\-]+\\.[A-Za-z]{2,}$' THEN 1 ELSE 0 END) AS invalid_emails,
    SUM(CASE WHEN registration_date IS NULL THEN 1 ELSE 0 END) AS null_dates,
    SUM(CASE WHEN campaign_id NOT IN (SELECT campaign_id FROM silver.campaigns_clean) THEN 1 ELSE 0 END) AS unknown_campaigns
FROM silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 12. Customer and campaign join validation
-- ---------------------------------------------------------------------------
-- Every customer must have found exactly one campaign, and the join must
-- not have multiplied rows.  multiplied_rows must be 0.

SELECT
    COUNT(*) AS rows_in_silver,
    COUNT(DISTINCT customer_id) AS distinct_customers,
    COUNT(*) - COUNT(DISTINCT customer_id) AS multiplied_rows,
    SUM(CASE WHEN campaign_name IS NULL THEN 1 ELSE 0 END) AS customers_without_campaign
FROM silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 13. Aggregation and calculation validation
-- ---------------------------------------------------------------------------
-- The three Gold tables must agree with each other and with Silver.
-- All four totals must be the same number (852 for the sample data).

SELECT
    (SELECT total_registrations FROM gold.total_registrations)   AS total_registrations,
    (SELECT COUNT(*) FROM silver.customers_clean)                AS silver_rows,
    (SELECT SUM(registration_count) FROM gold.registrations_by_country)  AS sum_by_country,
    (SELECT SUM(registration_count) FROM gold.registrations_by_campaign) AS sum_by_campaign
;


-- ---------------------------------------------------------------------------
-- 14. Data freshness validation
-- ---------------------------------------------------------------------------
-- The tables must have been rebuilt by the current run.  A pipeline that
-- failed silently would leave an old timestamp behind.

SELECT
    MAX(_loaded_at) AS newest_silver_row,
    CURRENT_TIMESTAMP() AS now,
    ROUND((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(MAX(_loaded_at))) / 60, 1) AS age_in_minutes
FROM silver.customers_clean;


-- ---------------------------------------------------------------------------
-- 15. Re-run and duplicate prevention
-- ---------------------------------------------------------------------------
-- Run the pipeline twice and compare.  The counts must be identical; if the
-- tables were appended to instead of overwritten, they would double.

SELECT
    (SELECT COUNT(*) FROM silver.customers_clean)     AS silver_rows,
    (SELECT COUNT(DISTINCT customer_id) FROM silver.customers_clean) AS distinct_customers,
    (SELECT COUNT(*) FROM gold.total_registrations)   AS gold_total_rows,
    (SELECT COUNT(*) FROM gold.registrations_by_country) AS gold_country_rows
;
