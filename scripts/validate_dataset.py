import csv
from pathlib import Path
from collections import Counter

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

FILES = [
    "amazon-purchases.csv",
    "survey.csv",
    "fields.csv"
]

for filename in FILES:

    path = DATA_DIR / filename

    print(f"DATASET: {filename}")
    print("=" * 80)

    if not path.exists():
        print("File not found.")
        continue

    size = path.stat().st_size

    print(f"File size (bytes) : {size:,}")
    print(f"File size (MB)    : {size / 1_000_000:.2f}")
    print(f"File size (MiB)   : {size / 1024**2:.2f}")

    missing = Counter()
    total_rows = 0
    invalid_rows = 0

    with path.open(
        encoding="utf-8-sig", newline=""
    ) as file:

        reader = csv.reader(file)
        columns = next(reader)

        print(f"Total columns     : {len(columns)}")

        for row in reader:

            total_rows += 1

            if len(row) != len(columns):
                invalid_rows += 1
                continue

            for column, value in zip(columns, row):

                if not value.strip():
                    missing[column] += 1

    valid_rows = total_rows - invalid_rows

    print(f"Total records     : {total_rows:,}")
    print(f"Valid rows        : {valid_rows:,}")
    print(f"Invalid rows      : {invalid_rows:,}")

    print("\nCOLUMN SUMMARY")
 

    print(
        f"{'Column':<48}"
        f"{'Missing':>15}"
        f"{'Percentage':>15}"
    )



    for column in columns:

        count = missing[column]

        percentage = (
            count / valid_rows * 100
            if valid_rows else 0
        )

        print(
            f"{column:<48}"
            f"{count:>15,}"
            f"{percentage:>14.2f}%"
        )

print("\nDATASET VALIDATION COMPLETED")
