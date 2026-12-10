from decimal import Decimal
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# KONFIGURASI

KAFKA_SERVER = "kafka:9092"
TOPIC = "amazon-purchases"

with open(
    "/data/streaming/event_manifest.json",
    "r",
    encoding="utf-8"
) as reader:
    manifest = json.load(reader)

EXPECTED_EVENTS = manifest["total_events"]
EXPECTED_QUANTITY = manifest["total_quantity"]
EXPECTED_VALUE = Decimal(manifest["total_purchase_value"])

SCHEMA = """
    event_id STRING,
    order_date DATE,
    category STRING,
    quantity INT,
    purchase_value DECIMAL(23,2),
    event_timestamp TIMESTAMP
"""



# 1. MEMBUAT SPARK SESSION

spark = (
    SparkSession.builder
    .appName("Amazon-Kafka-Connection-Validation")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:


    # 2. MEMBACA PESAN DARI KAFKA

    raw = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "true")
        .load()
    )


    # 3. PARSING PESAN JSON

    events = (
        raw.select(
            F.from_json(
                F.col("value").cast("string"),
                SCHEMA
            ).alias("event"),
            "partition",
            "offset"
        )
        .select("event.*", "partition", "offset")
    )

    events.cache()

    print("\n=== SPARK KAFKA CONNECTION ===")
    print("Spark version :", spark.version)
    print("Kafka server  :", KAFKA_SERVER)
    print("Topic         :", TOPIC)
    print("Status        : CONNECTED")


    # 4. VALIDASI ISI EVENT

    invalid = events.filter(
        F.col("event_id").isNull()
        | F.col("order_date").isNull()
        | F.col("category").isNull()
        | F.col("quantity").isNull()
        | F.col("purchase_value").isNull()
        | F.col("event_timestamp").isNull()
        | (F.col("quantity") <= 0)
        | (F.col("purchase_value") <= 0)
    ).count()

    summary = events.agg(
        F.count("*").alias("total_events"),
        F.countDistinct("event_id").alias("unique_events"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("purchase_value").alias("total_value"),
        F.min("event_timestamp").alias("min_timestamp"),
        F.max("event_timestamp").alias("max_timestamp")
    ).first()

    print("\n=== DISTRIBUSI EVENT PER PARTITION ===")

    (
        events.groupBy("partition")
        .count()
        .orderBy("partition")
        .show()
    )

    print("\n=== CONTOH EVENT KAFKA ===")

    events.select(
        "event_id",
        "category",
        "quantity",
        "purchase_value",
        "event_timestamp"
    ).show(5, truncate=False)


    # 5. VALIDASI INTEGRITAS DATA

    print("\n=== VALIDASI EVENT KAFKA ===")

    print("Total event          :", summary["total_events"])
    print("Unique event ID      :", summary["unique_events"])
    print("Invalid event        :", invalid)
    print("Total quantity       :", summary["total_quantity"])
    print("Total purchase value :", summary["total_value"])

    print("Timestamp minimum    :", summary["min_timestamp"])
    print("Timestamp maksimum   :", summary["max_timestamp"])

    assert summary["total_events"] == EXPECTED_EVENTS
    assert summary["unique_events"] == EXPECTED_EVENTS
    assert invalid == 0

    assert summary["total_quantity"] == EXPECTED_QUANTITY
    assert summary["total_value"] == EXPECTED_VALUE

    print("\n=== HASIL AKHIR ===")
    print("Status             : SUCCESS")
    print("Event count match  : True")
    print("Unique ID match    : True")
    print("Quantity match     : True")
    print("Purchase value match: True")
    print("Data siap diproses dengan Structured Streaming.")

    events.unpersist()

finally:
    spark.stop()