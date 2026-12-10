from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Konfigurasi sumber dan output data
SOURCE = "/data/processed/data_gabungan"
OUTPUT = "/data/streaming/events_prepared"
TARGET_EVENTS = 100_000

# Membuat Spark Session
spark = (
    SparkSession.builder
    .appName("Amazon-Streaming-Event-Preparation")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # 1. Membaca dataset hasil preprocessing

    df = spark.read.parquet(SOURCE)

    print("\n=== DATASET SUMBER ===")
    print("Jumlah record :", df.count())
    print("Jumlah atribut:", len(df.columns))


    # 2. Memilih atribut yang diperlukan

    selected = df.select(
        "order_date",
        "category",
        "quantity",
        "purchase_value"
    )


    # 3. Mengambil 100.000 catatan pembelian

    sampled = (
        selected
        .sample(
            withReplacement=False,
            fraction=0.10,
            seed=42
        )
        .limit(TARGET_EVENTS)
    )


    # 4. Membuat ID teknis untuk setiap event

    events = (
        sampled
        .withColumn(
            "event_id",
            F.format_string(
                "EVT%012d",
                F.monotonically_increasing_id()
            )
        )
        .withColumn(
            "order_date",
            F.date_format("order_date", "yyyy-MM-dd")
        )
        .select(
            "event_id",
            "order_date",
            "category",
            "quantity",
            "purchase_value"
        )
    )


    # 5. Menyimpan dalam format JSON Lines

    events.coalesce(1).write.mode(
        "errorifexists"
    ).json(OUTPUT)


    # 6. Membaca kembali hasil penyimpanan

    saved = spark.read.schema(
        """
        event_id STRING,
        order_date STRING,
        category STRING,
        quantity INT,
        purchase_value DECIMAL(23,2)
        """
    ).json(OUTPUT)


    # 7. Validasi kualitas event

    invalid = saved.filter(
        F.col("event_id").isNull()
        | F.col("order_date").isNull()
        | F.col("category").isNull()
        | F.col("quantity").isNull()
        | F.col("purchase_value").isNull()
        | (F.col("quantity") <= 0)
        | (F.col("purchase_value") <= 0)
    ).count()

    summary = saved.agg(
        F.count("*").alias("total_events"),
        F.countDistinct("event_id").alias("unique_events"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("purchase_value").alias("total_purchase_value"),
        F.min("order_date").alias("min_date"),
        F.max("order_date").alias("max_date")
    ).first()

    print("\n=== VALIDASI EVENT STREAMING ===")

    print("Total event          :", summary["total_events"])
    print("Unique event ID      :", summary["unique_events"])
    print("Invalid event        :", invalid)
    print("Total quantity       :", summary["total_quantity"])
    print("Total purchase value :", summary["total_purchase_value"])
    print("Tanggal minimum      :", summary["min_date"])
    print("Tanggal maksimum     :", summary["max_date"])

    print("\n=== CONTOH EVENT ===")
    saved.show(5, truncate=False)


    # 8. Validasi akhir

    assert summary["total_events"] == TARGET_EVENTS
    assert summary["unique_events"] == TARGET_EVENTS
    assert invalid == 0

    print("\n=== HASIL AKHIR ===")
    print("Status : SUCCESS")
    print("Format : JSON Lines")
    print("Output :", OUTPUT)
    print("Data siap dikirim ke Kafka.")

finally:
    spark.stop()