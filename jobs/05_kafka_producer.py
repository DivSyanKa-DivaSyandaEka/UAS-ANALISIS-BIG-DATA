import json
import time
import subprocess

from pathlib import Path
from datetime import datetime, timezone


# KONFIGURASI

ROOT = Path(__file__).resolve().parent.parent

SOURCE = ROOT / "data" / "streaming" / "events_prepared"

TOPIC = "amazon-purchases"
TARGET_EVENTS = 100_000
BATCH_SIZE = 10_000
DELAY_SECONDS = 10

KAFKA_EXEC = [
    "docker", "compose", "exec", "-T",
    "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m",
    "kafka"
]



# 1. FUNGSI PEMERIKSAAN OFFSET KAFKA

def get_offsets():
    command = KAFKA_EXEC + [
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", TOPIC,
        "--time", "-1"
    ]

    result = subprocess.run(
        command,
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True
    )

    offsets = {}

    for line in result.stdout.splitlines():
        if line.startswith(f"{TOPIC}:"):
            _, partition, offset = line.split(":")
            offsets[int(partition)] = int(offset)

    if set(offsets) != {0, 1, 2}:
        raise RuntimeError(
            "Offset ketiga partition belum berhasil dibaca."
        )

    return offsets



# 2. VALIDASI FILE SUMBER

files = sorted(SOURCE.glob("part-*.json"))

if not files:
    raise FileNotFoundError(
        "File JSON Lines tidak ditemukan."
    )

total_source = 0

for file in files:
    with file.open("r", encoding="utf-8") as reader:
        total_source += sum(
            1 for line in reader if line.strip()
        )

print("\n=== VALIDASI SUMBER EVENT ===")
print("Jumlah file JSON :", len(files))
print("Jumlah event     :", total_source)
print("Target event     :", TARGET_EVENTS)

if total_source != TARGET_EVENTS:
    raise RuntimeError("Jumlah event tidak sesuai target.")



# 3. VALIDASI OFFSET SEBELUM PENGIRIMAN

before = get_offsets()

print("\n=== OFFSET SEBELUM PENGIRIMAN ===")

for partition, offset in sorted(before.items()):
    print(f"Partition {partition}: {offset}")

if any(offset != 0 for offset in before.values()):
    raise RuntimeError(
        "Topic sudah berisi pesan. "
        "Pengiriman dihentikan untuk mencegah duplikasi."
    )



# 4. KONFIGURASI KAFKA PRODUCER

command = KAFKA_EXEC + [
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", TOPIC,
    "--producer-property", "acks=all",
    "--producer-property", "enable.idempotence=true",
    "--producer-property", "buffer.memory=8388608"
]

sent = 0
start_time = time.monotonic()

print("\n=== PROSES PENGIRIMAN EVENT ===")

with subprocess.Popen(
    command,
    cwd=ROOT,
    stdin=subprocess.PIPE
) as producer:


    # 5. MEMBACA DAN MENGIRIM EVENT

    for file in files:

        with file.open("r", encoding="utf-8") as reader:

            for line in reader:

                if not line.strip():
                    continue

                event = json.loads(line)

                # Menambahkan waktu simulasi pengiriman
                event["event_timestamp"] = (
                    datetime.now(timezone.utc)
                    .isoformat(timespec="milliseconds")
                    .replace("+00:00", "Z")
                )

                message = json.dumps(
                    event,
                    ensure_ascii=False
                ) + "\n"

                producer.stdin.write(
                    message.encode("utf-8")
                )

                sent += 1

                # Pengiriman secara bertahap
                if sent % BATCH_SIZE == 0:

                    producer.stdin.flush()

                    print(
                        f"Batch {sent // BATCH_SIZE:02d} | "
                        f"Event diteruskan: "
                        f"{sent}/{TARGET_EVENTS}",
                        flush=True
                    )

                    if sent < TARGET_EVENTS:
                        time.sleep(DELAY_SECONDS)

    producer.stdin.close()

    return_code = producer.wait()

    if return_code != 0:
        raise RuntimeError(
            f"Kafka producer gagal: {return_code}"
        )



# 6. VALIDASI OFFSET SETELAH PENGIRIMAN

after = get_offsets()

print("\n=== OFFSET SETELAH PENGIRIMAN ===")

total_received = 0

for partition, offset in sorted(after.items()):

    difference = offset - before[partition]

    total_received += difference

    print(
        f"Partition {partition}: "
        f"{difference} pesan"
    )



# 7. VALIDASI AKHIR

duration = time.monotonic() - start_time

print("\n=== VALIDASI PENGIRIMAN EVENT ===")
print("Topic              :", TOPIC)
print("Target event       :", TARGET_EVENTS)
print("Event diteruskan   :", sent)
print("Event pada Kafka   :", total_received)
print("Selisih            :", sent - total_received)
print("Durasi (detik)     :", round(duration, 2))

if sent != TARGET_EVENTS or total_received != TARGET_EVENTS:
    raise RuntimeError("Validasi jumlah event gagal.")

print("\n=== HASIL AKHIR ===")
print("Status : SUCCESS")
print("100.000 event berhasil dikirim ke Kafka.")