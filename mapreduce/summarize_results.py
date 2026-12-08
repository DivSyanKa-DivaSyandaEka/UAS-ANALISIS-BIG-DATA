import csv
from pathlib import Path

# Define input and output paths
BASE_DIR = Path(__file__).resolve().parent
RESULT_DIR = BASE_DIR / "results"

INPUT_FILE = RESULT_DIR / "category_count.tsv"
OUTPUT_FILE = RESULT_DIR / "top_10_categories.csv"

# Read MapReduce results
data = []

with INPUT_FILE.open(encoding="utf-8-sig", newline="") as file:
    reader = csv.reader(file, delimiter="\t")

    for row in reader:
        category = row[0]
        count = int(row[1])
        data.append((category, count))

# Calculate total records
total_records = sum(count for _, count in data)

# Identify missing categories
unknown_count = sum(
    count for category, count in data
    if category == "Unknown"
)

# Exclude Unknown from product category ranking
valid_categories = [
    (category, count)
    for category, count in data
    if category != "Unknown"
]

# Sort categories by purchase record count
top_10 = sorted(
    valid_categories,
    key=lambda x: x[1],
    reverse=True
)[:10]

# Display summary
print("AMAZON PURCHASE CATEGORY SUMMARY")


print(f"Total records       : {total_records:,}")
print(f"Total groups        : {len(data):,}")
print(f"Known categories    : {len(valid_categories):,}")
print(f"Missing category    : {unknown_count:,}")
print(f"Missing percentage  : {unknown_count / total_records * 100:.2f}%")

print("\nTOP 10 PRODUCT CATEGORIES")

print(f"{'Rank':<6}{'Category':<40}{'Records':>12}{'Share':>12}")


# Export summary to CSV
with OUTPUT_FILE.open(
    "w", encoding="utf-8", newline=""
) as file:

    writer = csv.writer(file)

    writer.writerow([
        "Rank",
        "Category",
        "Purchase_Record_Count",
        "Percentage_of_Total"
    ])

    for rank, (category, count) in enumerate(top_10, 1):
        percentage = count / total_records * 100

        print(
            f"{rank:<6}{category:<40}"
            f"{count:>12,}{percentage:>11.2f}%"
        )

        writer.writerow([
            rank,
            category,
            count,
            round(percentage, 4)
        ])


print(f"Output saved to: {OUTPUT_FILE}")