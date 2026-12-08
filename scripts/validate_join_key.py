import csv
from pathlib import Path
from collections import Counter

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

PURCHASE_FILE = DATA_DIR / "amazon-purchases.csv"
SURVEY_FILE = DATA_DIR / "survey.csv"

KEY = "Survey ResponseID"

# Read survey IDs
survey_ids = Counter()

with SURVEY_FILE.open(
    encoding="utf-8-sig", newline=""
) as file:

    reader = csv.DictReader(file)

    for row in reader:
        survey_ids[row[KEY]] += 1

# Read purchase IDs
purchase_ids = Counter()

with PURCHASE_FILE.open(
    encoding="utf-8-sig", newline=""
) as file:

    reader = csv.DictReader(file)

    for row in reader:
        purchase_ids[row[KEY]] += 1

# Validate join key
total_purchases = sum(purchase_ids.values())
total_surveys = sum(survey_ids.values())

duplicate_survey_ids = sum(
    1 for count in survey_ids.values()
    if count > 1
)

matched_ids = (
    set(purchase_ids) & set(survey_ids)
)

unmatched_purchase_ids = (
    set(purchase_ids) - set(survey_ids)
)

unmatched_survey_ids = (
    set(survey_ids) - set(purchase_ids)
)

matched_records = sum(
    purchase_ids[key]
    for key in matched_ids
)

unmatched_records = (
    total_purchases - matched_records
)

# Estimate left join output rows
expected_join_rows = sum(
    count * max(1, survey_ids.get(key, 0))
    for key, count in purchase_ids.items()
)

# Display results
print("JOIN KEY VALIDATION")


print(f"Join key                : {KEY}")
print(f"Purchase records        : {total_purchases:,}")
print(f"Survey records          : {total_surveys:,}")
print(f"Unique purchase IDs     : {len(purchase_ids):,}")
print(f"Unique survey IDs       : {len(survey_ids):,}")
print(f"Duplicate survey IDs    : {duplicate_survey_ids:,}")
print(f"Matched IDs             : {len(matched_ids):,}")
print(f"Unmatched purchase IDs  : {len(unmatched_purchase_ids):,}")
print(f"Unmatched survey IDs    : {len(unmatched_survey_ids):,}")
print(f"Matched records         : {matched_records:,}")
print(f"Unmatched records       : {unmatched_records:,}")
print(f"Match rate              : {matched_records / total_purchases * 100:.2f}%")
print(f"Expected left join rows : {expected_join_rows:,}")


if duplicate_survey_ids == 0 and unmatched_records == 0:
    print("VALIDATION: PASSED")
    print("Join key is suitable for a many-to-one join.")
else:
    print("VALIDATION: NEEDS REVIEW")

