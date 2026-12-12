from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Validate Integrated Data Quality")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    # Membaca dataset gabungan dari HDFS
    input_path = (
        "hdfs://namenode:8020/user/hadoop/clean/data_gabungan"
    )

    df = spark.read.parquet(input_path)

    # Fungsi untuk menghitung jumlah baris
    # yang memenuhi kondisi tertentu
    def count_condition(condition):
        return F.count(F.when(condition, 1))


    # 1. VALIDASI MISSING VALUES
    

    missing_checks = []

    for field in df.schema.fields:
        column = F.col(field.name)
        condition = column.isNull()

        if isinstance(field.dataType, StringType):
            condition = (
                condition
                | (F.trim(column) == "")
                | (F.upper(F.trim(column)) == "NULL")
            )

        missing_checks.append(
            count_condition(condition).alias(field.name)
        )

    missing_stats = df.agg(
        *missing_checks
    ).first().asDict()

    print("\n===== MISSING VALUES =====")

    for column, total in missing_stats.items():
        print(f"{column}: {total}")

    
    # 2. VALIDASI UNKNOWN VALUES
    

    unknown_stats = df.agg(
        count_condition(
            F.col("category") == "Unknown"
        ).alias("unknown_category"),

        count_condition(
            F.col("shipping_state") == "Unknown"
        ).alias("unknown_shipping_state")

    ).first().asDict()

    print("\n===== UNKNOWN VALUES =====")

    for column, total in unknown_stats.items():
        print(f"{column}: {total}")

    
    # 3. VALIDASI NILAI DAN KONSISTENSI DATA
    

    validity_stats = df.agg(
        count_condition(
            F.col("unit_price") <= 0
        ).alias("invalid_unit_price"),

        count_condition(
            F.col("quantity") <= 0
        ).alias("invalid_quantity"),

        count_condition(
            F.col("purchase_value") <= 0
        ).alias("invalid_purchase_value"),

        count_condition(
            ~F.col("purchase_value").eqNullSafe(
                F.col("unit_price") * F.col("quantity")
            )
        ).alias("incorrect_purchase_value"),

        count_condition(
            ~F.col("year").eqNullSafe(
                F.year("order_date")
            )
        ).alias("incorrect_year"),

        count_condition(
            ~F.col("month").eqNullSafe(
                F.month("order_date")
            )
        ).alias("incorrect_month"),

        count_condition(
            ~F.col("year").between(2018, 2022)
        ).alias("outside_analysis_period"),

        count_condition(
            ~F.col("month").between(1, 12)
        ).alias("invalid_month")

    ).first().asDict()

    print("\n===== DATA VALIDITY =====")

    for column, total in validity_stats.items():
        print(f"{column}: {total}")

   
    # 4. VERIFIKASI HASIL DENGAN EXPECTED VALUES
    

    expected_missing = {
        column: 0 for column in df.columns
    }

    expected_missing["product_title"] = 89506
    expected_missing["product_code"] = 963

    for column, expected in expected_missing.items():
        assert missing_stats[column] == expected, (
            f"Missing mismatch: {column}"
        )

    assert unknown_stats["unknown_category"] == 89235
    assert unknown_stats["unknown_shipping_state"] == 85834

    for column, total in validity_stats.items():
        assert total == 0, f"Invalid data: {column}"

    print("\nINTEGRATED DATA QUALITY VERIFIED")

finally:
    spark.stop()
