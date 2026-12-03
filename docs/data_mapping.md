# Source to target data mapping

This document describes how a row travels from the source CSV files to the
Gold tables, and exactly which rule is applied at each step. It is the
reference the test suite is written against: the expected results in
`tests/conftest.py` are calculated from these rules, independently of the
pipeline code.

## Layers at a glance

| Layer | Contents | Written by |
|-------|----------|------------|
| Bronze | Raw CSV rows, every value stored as text | Extract |
| Silver | Cleaned, validated, de-duplicated customer records | Transform |
| Silver | Rejected records with the reason they were rejected | Transform |
| Gold | Analytical tables used for reporting | Load |

## Table mapping

| Source file | Bronze table | Silver table | Gold tables |
|-------------|--------------|--------------|-------------|
| `data/customers.csv` | `bronze.customers_raw` | `silver.customers_clean`<br>`silver.customers_rejected` | `gold.total_registrations`<br>`gold.registrations_by_country`<br>`gold.registrations_by_campaign` |
| `data/campaigns.csv` | `bronze.campaigns_raw` | `silver.campaigns_clean` | `gold.registrations_by_campaign` |

## Column mapping for customers

| Source column | Bronze | Silver | Rule applied |
|---------------|--------|--------|--------------|
| `customer_id` | `customer_id` (string) | `customer_id` (string) | Trimmed, upper-cased. Used as the de-duplication key. |
| `first_name` | `first_name` (string) | `first_name` (string) | Trimmed, internal whitespace collapsed, Title Cased. Empty becomes `UNKNOWN`. |
| `last_name` | `last_name` (string) | `last_name` (string) | Trimmed, internal whitespace collapsed, Title Cased. Empty becomes `UNKNOWN`. |
| `email` | `email` (string) | `email` (string) | Trimmed, lower-cased. Must match the e-mail pattern. |
| `country` | `country` (string) | `country` (string) | Trimmed, internal whitespace collapsed, Title Cased. Empty becomes `UNKNOWN`. |
| `registration_date` | `registration_date` (string) | `registration_date` (date) | Trimmed, then parsed as `yyyy-MM-dd`. Must be a real calendar date within `2020-01-01` .. `2025-12-31`. |
| `campaign_id` | `campaign_id` (string) | `campaign_id` (string) | Trimmed, upper-cased. Must exist in the campaign dimension. |
| *(none)* | *(none)* | `campaign_name` (string) | Joined from `silver.campaigns_clean`. |
| *(none)* | *(none)* | `channel` (string) | Joined from `silver.campaigns_clean`. |
| *(none)* | *(none)* | `budget` (double) | Joined from `silver.campaigns_clean`. |
| *(none)* | *(none)* | `_source_row_number` (bigint) | Position of the row in the source file. Makes de-duplication deterministic and allows any row to be traced back to the CSV. |
| *(none)* | *(none)* | `_loaded_at` (timestamp) | Timestamp of the pipeline run that wrote the row. Used by the freshness check. |

## Column mapping for campaigns

| Source column | Bronze | Silver | Rule applied |
|---------------|--------|--------|--------------|
| `campaign_id` | `campaign_id` (string) | `campaign_id` (string) | Trimmed, upper-cased. |
| `campaign_name` | `campaign_name` (string) | `campaign_name` (string) | Trimmed, internal whitespace collapsed, Title Cased. |
| `channel` | `channel` (string) | `channel` (string) | Trimmed only. The source values are already clean (`SMS`, `Social Media`), so re-casing them would only damage them. |
| `budget` | `budget` (string) | `budget` (double) | Cast from text to a number. |

## Transformation rules

### Cleaning

1. **Trim** leading and trailing whitespace.
2. **Collapse** internal whitespace runs into a single space.
3. **Title Case** the name and country fields (`initcap`).
4. **Lower case** the e-mail address.
5. **Upper case** the customer and campaign ids.

### Validation

| Rule | Rejection reason | Condition |
|------|------------------|-----------|
| Missing customer id | `MISSING_CUSTOMER_ID` | The customer id is empty. Without it the row cannot be identified or de-duplicated. |
| Duplicate customer | `DUPLICATE_CUSTOMER_ID` | The customer id has already been seen in the file. The first occurrence is kept. |
| Missing e-mail | `MISSING_EMAIL` | The e-mail address is empty. |
| Invalid e-mail | `INVALID_EMAIL` | The address does not match `^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$`. |
| Missing date | `MISSING_REGISTRATION_DATE` | The registration date is empty. |
| Invalid date | `INVALID_REGISTRATION_DATE` | The date is not a real calendar date in `yyyy-MM-dd` form, or it falls outside `2020-01-01` .. `2025-12-31`. |
| Missing campaign | `MISSING_CAMPAIGN_ID` | The campaign id is empty. |
| Unknown campaign | `INVALID_CAMPAIGN_ID` | The campaign id does not exist in `campaigns.csv`. |

When a row breaks several rules, the reason reported is the first one in
the order above. A missing customer id is reported first, because without
it the row cannot be identified at all. A duplicate is reported next,
because a repeated row is redundant no matter what else is wrong with it.
Rows with a blank customer id are never treated as duplicates of each
other, they are simply rejected as missing an id.

### Imputation

Three optional attributes may be empty without invalidating the record:
`first_name`, `last_name` and `country`. They are filled with the literal
`UNKNOWN` so that the Silver table contains no NULL values at all and
downstream reporting never has to handle them.

### De-duplication

The customer id is the business key. The first occurrence in file order is
kept and the rest are rejected as `DUPLICATE_CUSTOMER_ID`. The rule is
applied inside Spark with a window function, so the pipeline never depends
on Python to decide which row survives.

## Reconciliation

The identity that must always hold:

```
bronze.customers_raw  =  silver.customers_clean  +  silver.customers_rejected
      1,000                     840                       160
```

The rejection table accounts for both the records that failed validation
(120 rows) and the records that were removed as duplicates (40 rows), so
nothing is lost. The check is implemented in `tests/test_etl.py` and again
in `sql/validation_queries.sql`.

## Gold tables

| Table | Grain | Columns |
|-------|-------|---------|
| `gold.total_registrations` | one row for the whole dataset | `total_registrations`, `_loaded_at` |
| `gold.registrations_by_country` | one row per country | `country`, `registration_count`, `_loaded_at` |
| `gold.registrations_by_campaign` | one row per campaign | `campaign_id`, `campaign_name`, `channel`, `budget`, `registration_count`, `_loaded_at` |

The two grouped Gold tables are calculated independently of each other, so
the fact that both add up to 840 is a real cross-check of the aggregation
logic rather than a restatement of it.
