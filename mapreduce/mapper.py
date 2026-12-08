import sys
import csv

# Read CSV records from standard input
reader = csv.reader(sys.stdin)

for row in reader:

    # Skip the CSV header
    if row and row[0] == "Order Date":
        continue

    # Validate the number of columns
    if len(row) != 8:
        sys.stderr.write(
            "reporter:counter:DataQuality,InvalidRows,1\n"
        )
        continue

    # Extract product category
    category = row[6].strip()

    # Handle missing categories
    if not category:
        category = "Unknown"
        sys.stderr.write(
            "reporter:counter:DataQuality,MissingCategory,1\n"
        )

    # Prevent tabs from interfering with Hadoop Streaming
    category = category.replace("\t", " ")

    # Emit key-value pairs
    sys.stdout.write("%s\t1\n" % category)

    sys.stderr.write(
        "reporter:counter:DataQuality,ValidRecords,1\n"
    )
