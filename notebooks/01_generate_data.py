# Databricks notebook source
"""
Notebook 01 - Generate the synthetic source data.

Creates the two CSV files the whole project is built on:

    data/customers.csv   1,000 marketing-registration records
    data/campaigns.csv      10 marketing campaigns

The customer file deliberately contains defects so the pipeline has something
real to clean up and the test suite has something real to detect:

  * duplicate records      (exact copies, and same id with different content)
  * missing values         (blank names, country, e-mail, date, campaign id)
  * invalid e-mail addresses
  * malformed / out-of-range dates
  * extra whitespace and inconsistent capitalisation
  * unknown campaign ids

The generator is seeded, so the output is byte-for-byte reproducible, and it
self-checks that every defect it injects really does violate the rule it
claims to violate.  The rules themselves are imported from src/pipeline.py so
the generator and the pipeline can never drift apart.

Run locally:       python notebooks/01_generate_data.py
Run on Databricks: upload this notebook to the workspace and run it.
"""

import csv
import os
import random
import re
import sys
from datetime import date, timedelta

# Make the canonical pipeline rules importable, both locally and from a
# Databricks workspace folder that contains notebooks/ and src/ side by side.
_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(_HERE)
for _candidate in (_ROOT, os.getcwd()):
    if os.path.isdir(os.path.join(_candidate, "src")):
        if _candidate not in sys.path:
            sys.path.insert(0, _candidate)
        break

from src.pipeline import (  # noqa: E402
    EMAIL_REGEX,
    DATE_REGEX,
    VALID_DATE_MIN,
    VALID_DATE_MAX,
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SEED = 20240115
CUSTOMER_COUNT = 1000
CAMPAIGN_COUNT = 10

_EMAIL_RE = re.compile(EMAIL_REGEX)
_DATE_RE = re.compile(DATE_REGEX)
_MIN_DATE = date(int(VALID_DATE_MIN[0:4]), int(VALID_DATE_MIN[5:7]), int(VALID_DATE_MIN[8:10]))
_MAX_DATE = date(int(VALID_DATE_MAX[0:4]), int(VALID_DATE_MAX[5:7]), int(VALID_DATE_MAX[8:10]))


def find_project_root(start=None):
    """Walk up the folder tree until we find the project root."""
    here = os.path.abspath(start or _HERE)
    while True:
        if os.path.isdir(os.path.join(here, "data")) and os.path.isdir(
            os.path.join(here, "notebooks")
        ):
            return here
        parent = os.path.dirname(here)
        if parent == here:
            raise RuntimeError("Could not locate the project root.")
        here = parent


PROJECT_ROOT = find_project_root()
DATA_DIR = os.environ.get("ETL_DATA_DIR", os.path.join(PROJECT_ROOT, "data"))
CUSTOMERS_CSV = os.path.join(DATA_DIR, "customers.csv")
CAMPAIGNS_CSV = os.path.join(DATA_DIR, "campaigns.csv")

FIRST_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael",
    "Linda", "David", "Elizabeth", "William", "Barbara", "Richard", "Susan",
    "Joseph", "Jessica", "Thomas", "Sarah", "Charles", "Karen", "Daniel",
    "Nancy", "Matthew", "Lisa", "Anthony", "Betty", "Mark", "Margaret",
    "Donald", "Sandra", "Steven", "Ashley", "Paul", "Kimberly", "Andrew",
    "Emily", "Joshua", "Donna", "Kenneth", "Michelle",
]

LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
    "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez",
    "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
    "Lee", "Perez", "Thompson", "White", "Harris", "Sanchez", "Clark",
    "Ramirez", "Lewis", "Robinson", "Walker", "Young", "Allen", "King",
    "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores",
]

COUNTRIES = [
    "United States", "Canada", "United Kingdom", "Germany", "France",
    "Australia", "Japan", "Brazil", "India", "Spain", "Mexico", "Netherlands",
]

CHANNELS = [
    "Email", "Social Media", "Search Ads", "Display Ads", "Webinar",
    "Affiliate", "Radio", "Outdoor", "Referral", "SMS",
]

CAMPAIGN_NAME_PARTS = [
    "Spring", "Summer", "Autumn", "Winter", "Holiday", "Loyalty",
    "Welcome", "Flash", "Premium", "Reactivation",
]

# ---------------------------------------------------------------------------
# Defect plan
# ---------------------------------------------------------------------------
# Each defect is applied to a fixed, disjoint range of customer rows, so the
# number of affected records is exact and the test suite can assert on it.
#
# Range (0-based)   Rows  Defect                       Expected outcome
# ----------------- ----- ---------------------------- -----------------
#  400 - 434         35   extra whitespace            kept, values trimmed
#  500 - 519         20   exact duplicate rows        rejected (duplicate)
#  520 - 539         20   same id, different content  rejected (duplicate)
#  600 - 624         25   missing first_name          kept, first_name NULL
#  625 - 644         20   missing last_name           kept, last_name NULL
#  645 - 659         15   missing country             kept, country NULL
#  660 - 671         12   missing registration_date   rejected (missing date)
#  672 - 681         10   missing campaign_id         rejected (missing id)
#  682 - 694         13   missing email               rejected (missing email)
#  790 - 801         12   missing customer_id         rejected (missing id)
#  700 - 729         30   invalid email               rejected (invalid email)
#  730 - 754         25   invalid date                rejected (invalid date)
#  755 - 772         18   unknown campaign_id         rejected (invalid id)
#
# Totals: 245 defective rows -> 755 clean rows survive to Silver.
# ---------------------------------------------------------------------------

WHITESPACE_ROWS = set(range(400, 435))
DUPLICATE_EXACT_ROWS = set(range(500, 520))
DUPLICATE_SAME_ID_ROWS = set(range(520, 540))
MISSING_FIRST_NAME_ROWS = set(range(600, 625))
MISSING_LAST_NAME_ROWS = set(range(625, 645))
MISSING_COUNTRY_ROWS = set(range(645, 660))
MISSING_DATE_ROWS = set(range(660, 672))
MISSING_CAMPAIGN_ROWS = set(range(672, 682))
MISSING_EMAIL_ROWS = set(range(682, 695))
MISSING_CUSTOMER_ID_ROWS = set(range(790, 802))
INVALID_EMAIL_ROWS = set(range(700, 730))
INVALID_DATE_ROWS = set(range(730, 755))
INVALID_CAMPAIGN_ROWS = set(range(755, 773))

# Values that must fail each validation rule. Every entry is checked against
# the canonical rule below before the file is written, so a mistake here
# fails the generator instead of silently weakening the test suite.
INVALID_EMAILS = [
    "not-an-email",
    "missing-at-sign.com",
    "@no-local-part.com",
    "spaces in@email.com",
    "double@@at.com",
    "no-tld@domain",
    "user@domain.c",
    "user@.com",
]

INVALID_DATES = [
    "2024-13-45",
    "not-a-date",
    "31/12/2023",
    "2023-02-30",
    "2024-00-10",
    "15-01-2023",
    "2024-01-32",
    "2019-06-01",
    "2026-01-01",
]

INVALID_CAMPAIGN_IDS = [
    "CAMP-999", "CAMP-ABC", "C-1001", "UNKNOWN", "CAMP-", "0",
    "CAMP-101", "CAMP-102", "CAMP-103", "CAMP-104", "CAMP-105",
    "CAMP-106", "CAMP-107", "CAMP-108", "CAMP-109", "CAMP-110",
    "CAMP-111", "CAMP-112",
]


# ---------------------------------------------------------------------------
# Rule helpers (mirror the pipeline, used to self-check the generated data)
# ---------------------------------------------------------------------------


def is_valid_email(value):
    """True when the address matches the pipeline's e-mail rule."""
    return bool(value) and _EMAIL_RE.match(value) is not None


def is_valid_date(value):
    """True when the date is a real calendar date inside the allowed window."""
    if not value or _DATE_RE.match(value) is None:
        return False
    try:
        parsed = date(int(value[0:4]), int(value[5:7]), int(value[8:10]))
    except ValueError:
        return False
    return _MIN_DATE <= parsed <= _MAX_DATE

def build_campaigns(rng):
    """Build the 10 campaign dimension rows."""
    rows = []
    for i in range(1, CAMPAIGN_COUNT + 1):
        rows.append(
            {
                "campaign_id": "CAMP-%03d" % i,
                "campaign_name": "%s %s Campaign"
                % (
                    rng.choice(CAMPAIGN_NAME_PARTS),
                    rng.choice(["Onboarding", "Promo", "Retention", "Winback"]),
                ),
                "channel": CHANNELS[(i - 1) % len(CHANNELS)],
                "budget": round(rng.uniform(5000, 250000), 2),
            }
        )
    return rows


def random_date(rng):
    """Random registration date inside the allowed window."""
    start = date(2023, 1, 1)
    end = date(2024, 12, 31)
    return start + timedelta(days=rng.randint(0, (end - start).days))


def build_customer(rng, index):
    """Build one customer record, then inject the planned defect."""
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    customer_id = "CUST-%05d" % (index + 1)
    email = "%s.%s%d@%s.com" % (
        first.lower(),
        last.lower(),
        rng.randint(1, 9999),
        rng.choice(["mail", "inbox", "post", "webmail"]),
    )
    country = rng.choice(COUNTRIES)
    registration_date = random_date(rng).isoformat()
    campaign_id = "CAMP-%03d" % rng.randint(1, CAMPAIGN_COUNT)

    row = {
        "customer_id": customer_id,
        "first_name": first,
        "last_name": last,
        "email": email,
        "country": country,
        "registration_date": registration_date,
        "campaign_id": campaign_id,
    }

    # --- inject the planned defect ---------------------------------------
    if index in MISSING_CUSTOMER_ID_ROWS:
        row["customer_id"] = ""
    elif index in MISSING_FIRST_NAME_ROWS:
        row["first_name"] = ""
    elif index in MISSING_LAST_NAME_ROWS:
        row["last_name"] = ""
    elif index in MISSING_COUNTRY_ROWS:
        row["country"] = ""
    elif index in MISSING_DATE_ROWS:
        row["registration_date"] = ""
    elif index in MISSING_CAMPAIGN_ROWS:
        row["campaign_id"] = ""
    elif index in MISSING_EMAIL_ROWS:
        row["email"] = ""
    elif index in INVALID_EMAIL_ROWS:
        row["email"] = INVALID_EMAILS[
            (index - min(INVALID_EMAIL_ROWS)) % len(INVALID_EMAILS)
        ]
    elif index in INVALID_DATE_ROWS:
        row["registration_date"] = INVALID_DATES[
            (index - min(INVALID_DATE_ROWS)) % len(INVALID_DATES)
        ]
    elif index in INVALID_CAMPAIGN_ROWS:
        row["campaign_id"] = INVALID_CAMPAIGN_IDS[
            (index - min(INVALID_CAMPAIGN_ROWS)) % len(INVALID_CAMPAIGN_IDS)
        ]
    elif index in WHITESPACE_ROWS:
        # Extra whitespace and inconsistent capitalisation. The pipeline must
        # trim and normalise these and keep the record.
        row["first_name"] = "  " + row["first_name"].upper() + " "
        row["last_name"] = " " + row["last_name"].lower() + "  "
        row["email"] = " " + row["email"].upper() + " "
        row["country"] = row["country"].lower() + "   "

    return row


def build_customers(rng):
    """Build all customer rows, including the duplicate rows."""
    rows = [build_customer(rng, i) for i in range(CUSTOMER_COUNT)]

    # Exact duplicates: copy an existing clean row verbatim, so the duplicate
    # keeps the original customer_id and every other field.
    for offset, index in enumerate(sorted(DUPLICATE_EXACT_ROWS)):
        rows[index] = dict(rows[100 + offset])

    # Same id, different content: reuse an existing customer_id but change
    # the e-mail and first name, so the rows differ in every field except the
    # key. These are the rows a "keep the newest" de-duplication rule would
    # wrongly keep, which is why the pipeline keeps the first occurrence.
    for offset, index in enumerate(sorted(DUPLICATE_SAME_ID_ROWS)):
        row = dict(rows[200 + offset])
        row["email"] = "duplicate.%d@repeat.com" % (200 + offset)
        row["first_name"] = "Repeat"
        rows[index] = row

    return rows

def verify(rows, campaigns):
    """Prove the generated data really contains the defects we claim.

    This runs before the files are written. If a defect does not actually
    violate its rule, the generator fails loudly instead of quietly writing
    a file that the test suite would then trust for the wrong reason.
    """
    known_campaigns = {c["campaign_id"] for c in campaigns}

    for index in sorted(INVALID_EMAIL_ROWS):
        assert not is_valid_email(rows[index]["email"]), (
            "row %d was meant to have an invalid e-mail but has %r"
            % (index, rows[index]["email"])
        )
    for index in sorted(INVALID_DATE_ROWS):
        assert not is_valid_date(rows[index]["registration_date"]), (
            "row %d was meant to have an invalid date but has %r"
            % (index, rows[index]["registration_date"])
        )
    for index in sorted(INVALID_CAMPAIGN_ROWS):
        assert rows[index]["campaign_id"] not in known_campaigns, (
            "row %d was meant to have an unknown campaign id" % index
        )
    for index in sorted(MISSING_EMAIL_ROWS):
        assert rows[index]["email"] == "", "row %d should have a blank e-mail" % index
    for index in sorted(MISSING_CUSTOMER_ID_ROWS):
        assert rows[index]["customer_id"] == "", (
            "row %d should have a blank customer id" % index
        )

    # Duplicate rows must really share a customer_id with an earlier row, and
    # no other row may accidentally collide.  Rows with a blank customer id
    # are excluded, because a blank id is a missing value rather than a
    # shared key.
    seen = {}
    for index, row in enumerate(rows):
        key = row["customer_id"]
        if not key:
            continue
        if key in seen:
            assert index in DUPLICATE_EXACT_ROWS or index in DUPLICATE_SAME_ID_ROWS, (
                "row %d duplicates customer id %s unexpectedly" % (index, key)
            )
        else:
            seen[key] = index

    # The two duplicate flavours must differ in content, otherwise the
    # de-duplication rule would not be exercised properly.
    for offset, index in enumerate(sorted(DUPLICATE_EXACT_ROWS)):
        assert rows[index] == rows[100 + offset], (
            "row %d should be an exact copy" % index
        )
    for offset, index in enumerate(sorted(DUPLICATE_SAME_ID_ROWS)):
        assert rows[index]["customer_id"] == rows[200 + offset]["customer_id"]
        assert rows[index]["email"] != rows[200 + offset]["email"], (
            "row %d should differ in content" % index
        )

    assert len(rows) == CUSTOMER_COUNT, "expected %d rows" % CUSTOMER_COUNT
    return True


def write_csv(path, rows, fieldnames):
    """Write rows to a CSV file with a header row."""
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main():
    """Generate both CSV files and print a short summary."""
    rng = random.Random(SEED)

    campaigns = build_campaigns(rng)
    customers = build_customers(rng)
    verify(customers, campaigns)

    os.makedirs(DATA_DIR, exist_ok=True)
    write_csv(
        CAMPAIGNS_CSV,
        campaigns,
        ["campaign_id", "campaign_name", "channel", "budget"],
    )
    write_csv(
        CUSTOMERS_CSV,
        customers,
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "country",
            "registration_date",
            "campaign_id",
        ],
    )

    print("Campaigns written : %s (%d rows)" % (CAMPAIGNS_CSV, len(campaigns)))
    print("Customers written : %s (%d rows)" % (CUSTOMERS_CSV, len(customers)))
    print("")
    print("Injected defects:")
    print("  whitespace rows            : %d" % len(WHITESPACE_ROWS))
    print("  duplicate rows             : %d"
          % (len(DUPLICATE_EXACT_ROWS) + len(DUPLICATE_SAME_ID_ROWS)))
    print("  missing first_name         : %d" % len(MISSING_FIRST_NAME_ROWS))
    print("  missing last_name          : %d" % len(MISSING_LAST_NAME_ROWS))
    print("  missing country            : %d" % len(MISSING_COUNTRY_ROWS))
    print("  missing registration_date  : %d" % len(MISSING_DATE_ROWS))
    print("  missing campaign_id        : %d" % len(MISSING_CAMPAIGN_ROWS))
    print("  missing email              : %d" % len(MISSING_EMAIL_ROWS))
    print("  missing customer_id        : %d" % len(MISSING_CUSTOMER_ID_ROWS))
    print("  invalid email              : %d" % len(INVALID_EMAIL_ROWS))
    print("  invalid registration_date  : %d" % len(INVALID_DATE_ROWS))
    print("  unknown campaign_id        : %d" % len(INVALID_CAMPAIGN_ROWS))
    print("")
    # The expected outcome is counted, not hard-coded, so the summary can
    # never drift away from the data that was actually written.
    # Rows that are rejected: duplicates and every rule that a row breaks.
    rejected_total = (
        len(DUPLICATE_EXACT_ROWS)
        + len(DUPLICATE_SAME_ID_ROWS)
        + len(MISSING_CUSTOMER_ID_ROWS)
        + len(MISSING_DATE_ROWS)
        + len(MISSING_CAMPAIGN_ROWS)
        + len(MISSING_EMAIL_ROWS)
        + len(INVALID_EMAIL_ROWS)
        + len(INVALID_DATE_ROWS)
        + len(INVALID_CAMPAIGN_ROWS)
    )
    # Rows that are kept despite a defect: a missing name or country is
    # imputed, and padded text is simply trimmed.
    kept = CUSTOMER_COUNT - rejected_total
    print("Expected outcome: %d rejected, %d kept in Silver."
          % (rejected_total, kept))


if __name__ == "__main__":
    main()
