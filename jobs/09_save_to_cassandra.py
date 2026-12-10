from decimal import Decimal
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# KONFIGURASI

SOURCE = "/data/streaming/window_results"

CASSANDRA_HOST = "cassandra"
KEYSPACE = "uas"
TABLE = "ringkasan_per_menit"

with open(
    "/data/streaming/event_manifest.json",
    "r",
    encoding="utf-8"
) as reader:
    manifest = json.load(reader)

EXPECTED_EVENTS = manifest["total_events"]
EXPECTED_QUANTITY = manifest["total_quantity"]
EXPECTED_VALUE = Decimal(manifest["total_purchase_value"])

COLUMNS = [
    "category",
    "window_start",
    "window_end",
    "event_count",
    "total_quantity",
    "total_purchase_value"
]



# 1. MEMBUAT SPARK SESSION

spark = (
    SparkSession.builder
    .appName("Amazon-Cassandra-Integration")
    .config("spark.cassandra.connection.host", CASSANDRA_HOST)
    .config("spark.cassandra.connection.port", "9042")
    .config("spark.cassandra.output.concurrent.writes", "2")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")



# 2. FUNGSI VALIDASI DATA

def validate_data(df, label):

    summary = df.agg(
        F.count("*").alias("total_rows"),

        F.countDistinct(
            "category", "window_start"
        ).alias("unique_keys"),

        F.countDistinct(
            "window_start"
        ).alias("total_windows"),

        F.countDistinct(
            "category"
        ).alias("total_categories"),

        F.sum("event_count").alias("total_events"),

        F.sum("total_quantity").alias("total_quantity"),

        F.sum("total_purchase_value").alias("total_value")

    ).first()

    invalid = df.filter(
        F.col("category").isNull()
        | F.col("window_start").isNull()
        | F.col("window_end").isNull()
        | F.col("event_count").isNull()
        | F.col("total_quantity").isNull()
        | F.col("total_purchase_value").isNull()
        | (F.col("event_count") <= 0)
        | (F.col("total_quantity") <= 0)
        | (F.col("total_purchase_value") <= 0)
        | (
            F.col("window_end").cast("long")
            - F.col("window_start").cast("long")
            != 60
        )
    ).count()

    print(f"\n=== {label} ===")

    print("Total rows           :", summary["total_rows"])
    print("Unique primary key   :", summary["unique_keys"])
    print("Jumlah window        :", summary["total_windows"])
    print("Jumlah kategori      :", summary["total_categories"])
    print("Total event          :", summary["total_events"])
    print("Total quantity       :", summary["total_quantity"])
    print("Total purchase value :", summary["total_value"])
    print("Invalid rows         :", invalid)

    assert summary["total_rows"] > 0

    assert (
        summary["unique_keys"]
        == summary["total_rows"]
    )

    assert summary["total_windows"] > 0
    assert summary["total_categories"] > 0
    assert summary["total_events"] == EXPECTED_EVENTS
    assert summary["total_quantity"] == EXPECTED_QUANTITY
    assert summary["total_value"] == EXPECTED_VALUE
    assert invalid == 0

    return summary.asDict()


try:


    # 3. MEMBACA HASIL STREAMING

    source = (
        spark.read.parquet(SOURCE)
        .select(*COLUMNS)
        .withColumn(
            "total_purchase_value",
            F.col("total_purchase_value")
            .cast("decimal(33,2)")
        )
        .cache()
    )

    print("\n=== KONFIGURASI CASSANDRA ===")

    print("Spark version :", spark.version)
    print("Host          :", CASSANDRA_HOST)
    print("Keyspace      :", KEYSPACE)
    print("Table         :", TABLE)

    source_summary = validate_data(
        source,
        "VALIDASI DATA SUMBER"
    )


    # 4. MENYIMPAN DATA KE CASSANDRA

    print("\n=== WRITING DATA TO CASSANDRA ===")

    (
        source.coalesce(2)
        .write
        .format("org.apache.spark.sql.cassandra")
        .options(
            table=TABLE,
            keyspace=KEYSPACE
        )
        .mode("append")
        .save()
    )

    print("Write status : SUCCESS")



    # 5. MEMBACA KEMBALI DARI CASSANDRA

    saved = (
        spark.read
        .format("org.apache.spark.sql.cassandra")
        .options(
            table=TABLE,
            keyspace=KEYSPACE
        )
        .load()
        .select(*COLUMNS)
        .withColumn(
            "total_purchase_value",
            F.col("total_purchase_value")
            .cast("decimal(33,2)")
        )
        .cache()
    )

    saved_summary = validate_data(
        saved,
        "VALIDASI DATA CASSANDRA"
    )



    # 6. MEMBANDINGKAN SELURUH BARIS DATA

    missing_rows = source.exceptAll(saved).count()

    extra_rows = saved.exceptAll(source).count()

    print("\n=== PERBANDINGAN DATA ===")

    print("Baris tidak ditemukan :", missing_rows)
    print("Baris berbeda/tambahan:", extra_rows)

    assert missing_rows == 0
    assert extra_rows == 0

    assert source_summary == saved_summary



    # 7. CONTOH QUERY BERDASARKAN KATEGORI

    print("\n=== CONTOH DATA CASSANDRA ===")

    (
        saved.filter(
            F.col("category") == "ABIS_BOOK"
        )
        .orderBy("window_start")
        .show(truncate=False)
    )


    # 8. HASIL AKHIR

    print("\n=== HASIL AKHIR ===")

    print("Status              : SUCCESS")
    print("Cassandra connection: SUCCESS")
    print("Write operation     : SUCCESS")
    print("Read operation      : SUCCESS")
    print("Row count match     : True")
    print("Event count match   : True")
    print("Quantity match      : True")
    print("Purchase value match: True")
    print("Data integrity match: True")
    print("Keyspace            :", KEYSPACE)
    print("Table               :", TABLE)

    print(
        f"{saved_summary['total_rows']} baris hasil streaming "
        "berhasil disimpan ke Cassandra."
    )

    source.unpersist()
    saved.unpersist()

finally:

    spark.stop()