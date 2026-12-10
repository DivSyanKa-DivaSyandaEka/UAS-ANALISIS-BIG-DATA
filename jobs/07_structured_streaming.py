from pathlib import Path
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

CHECKPOINT = "/data/streaming/checkpoint"
SNAPSHOTS = "/data/streaming/window_snapshots"
OUTPUT = "/data/streaming/window_results"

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
    .appName("Amazon-Structured-Streaming")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


try:


    # 2. MEMBACA STREAM DARI KAFKA

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "20000")
        .option("failOnDataLoss", "true")
        .load()
    )

    print("\n=== STREAMING CONFIGURATION ===")
    print("Spark version  :", spark.version)
    print("Kafka server   :", KAFKA_SERVER)
    print("Topic          :", TOPIC)
    print("Is streaming   :", raw.isStreaming)
    print("Window duration: 1 minute")
    print("Trigger        : Available Now")
    print("Output mode    : Complete")



    # 3. PARSING JSON

    events = (
        raw.select(
            F.from_json(
                F.col("value").cast("string"),
                SCHEMA
            ).alias("event")
        )
        .select("event.*")
    )



    # 4. VALIDASI FIELD EVENT

    valid_events = events.filter(
        F.col("event_id").isNotNull()
        & F.col("order_date").isNotNull()
        & F.col("category").isNotNull()
        & F.col("quantity").isNotNull()
        & F.col("purchase_value").isNotNull()
        & F.col("event_timestamp").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("purchase_value") > 0)
    )



    # 5. WINDOW AGGREGATION

    aggregated = (
        valid_events.groupBy(
            F.window(
                "event_timestamp",
                "1 minute"
            ),
            "category"
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum("quantity").alias("total_quantity"),
            F.sum("purchase_value").alias(
                "total_purchase_value"
            )
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category",
            "event_count",
            "total_quantity",
            "total_purchase_value"
        )
    )



    # 6. MENYIMPAN SNAPSHOT MICRO-BATCH

    def save_batch(batch_df, batch_id):

        batch_path = (
            f"{SNAPSHOTS}/batch_{batch_id:06d}"
        )

        (
            batch_df.coalesce(1)
            .write
            .mode("overwrite")
            .parquet(batch_path)
        )

        print(
            f"Micro-batch {batch_id} | "
            "Snapshot berhasil disimpan.",
            flush=True
        )



    # 7. MENJALANKAN STREAMING QUERY

    print("\n=== STREAMING EXECUTION ===")

    query = (
        aggregated.writeStream
        .queryName("amazon_window_aggregation")
        .outputMode("complete")
        .foreachBatch(save_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()



    # 8. PROGRESS STREAMING

    print("\n=== MICRO-BATCH PROGRESS ===")

    for progress in query.recentProgress:

        print(
            f"Batch {progress['batchId']} | "
            f"Input events: {progress['numInputRows']}"
        )


    # 9. MEMBACA SNAPSHOT TERAKHIR

    snapshots = sorted(
        path
        for path in Path(SNAPSHOTS).glob("batch_*")
        if path.is_dir()
        and (path / "_SUCCESS").exists()
    )

    if not snapshots:
        raise RuntimeError(
            "Snapshot hasil streaming tidak ditemukan."
        )

    latest_snapshot = snapshots[-1]

    result = spark.read.parquet(
        str(latest_snapshot)
    )

    print("\n=== HASIL WINDOW AGGREGATION ===")

    (
        result.orderBy(
            "window_start",
            F.desc("total_purchase_value")
        )
        .show(10, truncate=False)
    )



    # 10. RINGKASAN SETIAP WINDOW

    print("\n=== RINGKASAN PER WINDOW ===")

    (
        result.groupBy(
            "window_start",
            "window_end"
        )
        .agg(
            F.count("*").alias("category_groups"),
            F.sum("event_count").alias("total_events"),
            F.sum("total_quantity").alias(
                "total_quantity"
            ),
            F.sum("total_purchase_value").alias(
                "total_purchase_value"
            )
        )
        .orderBy("window_start")
        .show(truncate=False)
    )



    # 11. VALIDASI INTEGRITAS HASIL

    summary = result.agg(
        F.count("*").alias("aggregation_rows"),
        F.countDistinct("window_start").alias(
            "total_windows"
        ),
        F.countDistinct("category").alias(
            "total_categories"
        ),
        F.sum("event_count").alias("total_events"),
        F.sum("total_quantity").alias("total_quantity"),
        F.sum("total_purchase_value").alias(
            "total_purchase_value"
        )
    ).first()

    print("\n=== VALIDASI HASIL STREAMING ===")

    print("Jumlah hasil agregasi :", summary["aggregation_rows"])
    print("Jumlah window         :", summary["total_windows"])
    print("Jumlah kategori       :", summary["total_categories"])
    print("Total event           :", summary["total_events"])
    print("Total quantity        :", summary["total_quantity"])
    print("Total purchase value  :", summary["total_purchase_value"])

    assert summary["total_events"] == EXPECTED_EVENTS

    assert summary["total_quantity"] == EXPECTED_QUANTITY

    assert summary["total_purchase_value"] == EXPECTED_VALUE


    # 12. MENYIMPAN HASIL AKHIR

    (
        result.coalesce(1)
        .write
        .mode("overwrite")
        .parquet(OUTPUT)
    )

    saved = spark.read.parquet(OUTPUT)

    assert saved.count() == summary["aggregation_rows"]

    print("\n=== HASIL AKHIR ===")
    print("Status               : SUCCESS")
    print("Structured Streaming : SUCCESS")
    print("Window Aggregation   : SUCCESS")
    print("Event count match    : True")
    print("Quantity match       : True")
    print("Purchase value match : True")
    print("Checkpoint           :", CHECKPOINT)
    print("Output               :", OUTPUT)
    print("Format               : Parquet")
    print("Data siap disimpan ke Cassandra.")

finally:
    spark.stop()