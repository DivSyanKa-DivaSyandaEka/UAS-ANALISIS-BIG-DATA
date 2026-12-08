import sys

current_category = None
current_count = 0

# Read sorted key-value pairs from mapper
for line in sys.stdin:

    line = line.rstrip("\r\n")
    category, count = line.split("\t", 1)
    count = int(count)

    # Aggregate records with the same category
    if current_category == category:
        current_count += count

    else:
        if current_category is not None:
            sys.stdout.write(
                "%s\t%d\n" % (current_category, current_count)
            )

        current_category = category
        current_count = count

# Emit the final category
if current_category is not None:
    sys.stdout.write(
        "%s\t%d\n" % (current_category, current_count)
    )
