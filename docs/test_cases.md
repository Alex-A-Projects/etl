# Test cases

The suite contains 28 tests over the pipeline plus 12 negative tests that
prove the checks really do detect defects.

Every test uses the reusable validation functions in `src/validations.py`.
The expected values are calculated independently from `data/customers.csv`
by the reference implementation in `tests/conftest.py`, so a test fails
whenever the pipeline and the specification disagree. The expected values
are never read back from the pipeline's own output.

## Result of the last local run

| Suite | Tests | Result |
|-------|-------|--------|
| `tests/test_etl.py` | 28 | all passed |
| `tests/test_negative_defects.py` | 12 | all passed |
| **Total** | **40** | **all passed** |

Run time on a local laptop: about 60 seconds, most of which is Spark
start-up.

---

## Core test cases

### 1. Source record count
* **Test:** `test_source_record_count`, `test_source_campaign_count`
* **Question:** Did we read the whole source file?
* **How:** The Bronze row count is compared with the number of rows in the
  CSV file, counted independently in Python.
* **Expected:** 1,000 customer rows and 10 campaign rows.

### 2. Source to target reconciliation
* **Test:** `test_source_to_target_reconciliation`
* **Question:** Did every source row either reach Silver or get rejected?
* **How:** `bronze = silver + rejected` is checked, and both sides are
  compared with the independently calculated expectation.
* **Expected:** `1000 = 840 + 160`, with 0 unaccounted rows.
* **Note:** The reconciliation accounts for the de-duplicated records. They
  are in the rejection table with the reason `DUPLICATE_CUSTOMER_ID`, so
  they are counted rather than lost.

### 3. Duplicate record detection
* **Test:** `test_no_duplicate_records_in_silver`, `test_duplicates_are_rejected_with_reason`
* **Question:** Does each customer appear exactly once?
* **How:** The number of rows is compared with the number of distinct
  customer ids, and the number of duplicate rejections is checked.
* **Expected:** 840 rows, 840 distinct ids, 40 duplicate rejections.

### 4. NULL value validation
* **Test:** `test_no_null_values_in_silver`
* **Question:** Are there any gaps in the Silver table?
* **How:** Every one of the 10 business columns is counted for NULLs.
* **Expected:** No NULLs at all, because missing optional attributes were
  filled with `UNKNOWN`.

### 5. Schema validation
* **Test:** `test_silver_schema_matches_expectation`
* **Question:** Has the table structure changed?
* **How:** The column names, their order and their types are compared with
  the expected schema.
* **Expected:** 12 columns in the expected order with the expected types.

### 6. Data type validation
* **Test:** `test_column_data_types_are_correct`
* **Question:** Are the columns stored in the right types?
* **How:** The individual column types are checked.
* **Expected:** `registration_date` is a `date`, `budget` is a `double`,
  `customer_id` and `email` are strings.

### 7. Missing record detection
* **Test:** `test_no_missing_records`
* **Question:** Was a valid record dropped without being rejected?
* **How:** The customer ids in Silver are compared with the list of ids
  that should have survived, calculated in Python from the source file.
* **Expected:** All 840 expected records are present.

### 8. Unexpected target record detection
* **Test:** `test_no_unexpected_records`
* **Question:** Did the pipeline invent a customer that was not in the
  source?
* **How:** Every customer id in Silver is looked up in the Bronze table.
* **Expected:** No unexpected records.

### 9. Name and e-mail transformation validation
* **Test:** `test_name_and_email_transformation`, `test_whitespace_was_trimmed`
* **Question:** Were the cleaning rules applied?
* **How:** The values are compared with their own trimmed, Title Cased and
  lower-cased forms.
* **Expected:** No padding left, names in Title Case, e-mail addresses in
  lower case.

### 10. Date format validation
* **Test:** `test_registration_date_format`, `test_registration_date_is_a_date_column`
* **Question:** Is every date a real date, and is it stored as a date?
* **How:** The date is checked against the allowed window and the column
  type is checked.
* **Expected:** All dates between 2023-01-01 and 2024-12-31, stored as a
  `date` and not as text.

### 11. Data filtering validation
* **Test:** `test_invalid_records_were_filtered`, `test_rejected_records_have_a_reason`
* **Question:** Did any invalid record reach Silver, and is every rejected
  record explained?
* **How:** The e-mail pattern, the date and the campaign id are re-checked
  on the Silver table, and every row in the rejection table must carry a
  reason.
* **Expected:** No invalid record in Silver, and a reason on every rejected
  record.

### 12. Customer and campaign join validation
* **Test:** `test_customer_campaign_join`, `test_join_did_not_lose_or_multiply_rows`
* **Question:** Did every customer find exactly one campaign?
* **How:** Rows without a campaign are counted, and the row count is
  compared with the number of distinct customers. A left join against a
  dimension with duplicate keys would multiply rows, and this is what
  catches it.
* **Expected:** 840 rows for 840 distinct customers, no customer without a
  campaign.

### 13. Aggregation and calculation validation
* **Test:** `test_gold_aggregations_match_source`, `test_gold_total_equals_expected_total`, `test_country_and_campaign_counts_reconcile`
* **Question:** Do the Gold tables tell the same story as Silver?
* **How:** The headline total is compared with the Silver row count, and
  the two grouped Gold tables are compared with each other.
* **Expected:** All four totals are 840.

### 14. Data freshness validation
* **Test:** `test_data_is_fresh`, `test_gold_tables_are_fresh`
* **Question:** Were the tables rebuilt by the current run?
* **How:** The newest `_loaded_at` value is compared with the current time.
* **Expected:** The data is less than 60 minutes old.
* **Why it matters:** Without this check, a pipeline that failed silently
  would leave the previous run's data in place and every other test would
  still pass.

### 15. Pipeline re-run and duplicate prevention
* **Test:** `test_rerun_does_not_duplicate_data`, `test_rerun_keeps_customer_ids_unique`
* **Question:** What happens when the pipeline runs a second time?
* **How:** The pipeline is run again and the row counts before and after
  are compared.
* **Expected:** The counts are unchanged, because the tables are written
  with `mode="overwrite"`. If that were changed to `append` by mistake,
  every run would double the tables and this test would fail.

---

## Negative test cases

A suite that only ever sees good data cannot show that it works. These
tests break the data deliberately and assert that the matching check
reports a failure. If one of them ever fails, it means a validation check
has become useless.

| Test | Defect injected | Check that must catch it |
|------|-----------------|--------------------------|
| `test_negative_detects_duplicate_customer_ids` | a row is duplicated | `validate_no_duplicates` |
| `test_negative_detects_null_values` | an e-mail is set to NULL | `validate_no_nulls` |
| `test_negative_detects_invalid_email` | an e-mail is set to `this-is-not-an-email` | `validate_filtering` |
| `test_negative_detects_untrimmed_text` | a name is set to `"  Padded  "` | `validate_transformation` |
| `test_negative_detects_broken_reconciliation` | the counts do not add up | `validate_reconciliation` |
| `test_negative_detects_wrong_aggregation` | the Gold total is wrong | `validate_aggregation_totals` |
| `test_negative_detects_missing_record` | a record is absent from the target | `validate_no_missing_records` |
| `test_negative_detects_unexpected_record` | a record is not in the source | `validate_no_unexpected_records` |
| `test_negative_detects_stale_data` | the load timestamp is set to 2020 | `validate_freshness` |
| `test_negative_detects_non_idempotent_rerun` | the counts change between runs | `validate_rerun_is_idempotent` |
| `test_negative_detects_wrong_rejection_reasons` | a rejection count is wrong | `validate_rejection_reasons` |
| `test_negative_detects_schema_drift` | a column is renamed | `validate_schema` |
| `test_negative_detects_bad_date` | a date falls outside the window | `validate_date_format` |

## How the checks were verified

The suite was validated by deliberately breaking the pipeline and
confirming that the right tests fail:

* **De-duplication disabled** (keep two rows per customer id) made 10 tests
  fail, including the reconciliation check (`880 != 840`), the duplicate
  check and the join check.
* **E-mail validation disabled** made 6 tests fail, including the filtering
  check (`30 rows have an invalid e-mail`) and the rejection reason check.

Both mutations were reverted afterwards and the full suite passes again.

## Portability check

The whole pipeline was also run with Spark's strictest date parser policy
forced on:

```python
spark.conf.set("spark.sql.legacy.timeParserPolicy", "EXCEPTION")
```

The result was identical (1,000 source / 840 Silver / 160 rejected, with
the same rejection breakdown). The pipeline validates the calendar
arithmetically and only then lets Spark parse the date, so it behaves the
same way on Databricks runtimes that default to `EXCEPTION` and on those
that default to `CORRECTED`.
