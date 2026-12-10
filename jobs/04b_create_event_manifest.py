import json

from pathlib import Path
from decimal import Decimal


# KONFIGURASI

ROOT = Path(__file__).resolve().parent.parent

SOURCE = ROOT / "data" / "streaming" / "events_prepared"

OUTPUT = ROOT / "data" / "streaming" / "event_manifest.json"

TARGET_EVENTS = 100_000



# 1. MEMERIKSA FILE SUMBER

files = sorted(SOURCE.glob("part-*.json"))

if not files:
    raise FileNotFoundError(
        "File event JSON Lines tidak ditemukan."
    )



# 2. MENGHITUNG INDIKATOR VALIDASI

total_events = 0
total_quantity = 0
total_value = Decimal("0.00")

event_ids = set()

for file in files:

    with file.open("r", encoding="utf-8") as reader:

        for line in reader:

            if not line.strip():
                continue

            event = json.loads(
                line,
                parse_float=Decimal
            )

            event_id = event["event_id"]
            quantity = event["quantity"]
            value = Decimal(str(event["purchase_value"]))

            assert isinstance(event_id, str) and event_id
            assert event_id not in event_ids
            assert type(quantity) is int and quantity > 0
            assert value.is_finite() and value > 0

            event_ids.add(event_id)

            total_events += 1
            total_quantity += quantity
            total_value += value



# 3. VALIDASI DATA

assert total_events == TARGET_EVENTS
assert len(event_ids) == TARGET_EVENTS



# 4. MEMBUAT MANIFEST

manifest = {
    "total_events": total_events,
    "unique_events": len(event_ids),
    "total_quantity": total_quantity,
    "total_purchase_value": format(total_value, ".2f")
}

with OUTPUT.open("w", encoding="utf-8") as writer:

    json.dump(
        manifest,
        writer,
        indent=4
    )



# 5. MENAMPILKAN HASIL

print("\n=== STREAMING EVENT MANIFEST ===")

print(json.dumps(manifest, indent=4))

print("\n=== HASIL AKHIR ===")

print("Status : SUCCESS")
print("Output :", OUTPUT)
print("Manifest siap digunakan untuk validasi.")