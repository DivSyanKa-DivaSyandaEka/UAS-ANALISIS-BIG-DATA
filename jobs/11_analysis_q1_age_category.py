from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Q1 - Product Category Preference by Age Group")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi input dan output HDFS
HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_gabungan"
OUTPUT_PATH = f"{HDFS}/output/analysis/q1_age_category"

try:
    
    # 1. MEMBACA DATASET GABUNGAN
    

    df = spark.read.parquet(INPUT_PATH).select(
        "survey_response_id",
        "age_group",
        "category"
    )

    
    # 2. MENGHITUNG CAKUPAN KATEGORI PER USIA
    

    coverage = (
        df.groupBy("age_group")
        .agg(
            F.count("*").alias("total_purchase_records"),

            F.countDistinct("survey_response_id")
            .alias("total_respondents"),

            F.count(
                F.when(F.col("category") != "Unknown", 1)
            ).alias("known_category_records"),

            F.count(
                F.when(F.col("category") == "Unknown", 1)
            ).alias("unknown_category_records")
        )
        .withColumn(
            "category_coverage_pct",
            F.round(
                F.col("known_category_records")
                / F.col("total_purchase_records") * 100,
                4
            )
        )
        .withColumn(
            "small_group",
            F.col("total_respondents") < 10
        )
    )

    
    # 3. MENGHITUNG PEMBELIAN SETIAP KATEGORI
    
    known_df = df.filter(
        F.col("category") != "Unknown"
    )

    category_counts = (
        known_df.groupBy("age_group", "category")
        .agg(
            F.count("*").alias("category_purchase_records")
        )
    )

    
    # 4. MENGHITUNG PROPORSI DAN PERINGKAT
    

    ranking_window = (
        Window.partitionBy("age_group")
        .orderBy(
            F.desc("category_purchase_records"),
            F.asc("category")
        )
    )

    category_preference = (
        category_counts.join(
            coverage.select(
                "age_group",
                "total_respondents",
                "known_category_records",
                "small_group"
            ),
            on="age_group",
            how="inner"
        )
        .withColumn(
            "category_share_pct",
            F.round(
                F.col("category_purchase_records")
                / F.col("known_category_records") * 100,
                4
            )
        )
        .withColumn(
            "category_rank",
            F.row_number().over(ranking_window)
        )
    )

    
    # 5. VALIDASI HASIL ANALISIS
    

    totals = coverage.agg(
        F.sum("total_purchase_records").alias("total_records"),
        F.sum("total_respondents").alias("total_respondents"),
        F.sum("known_category_records").alias("known_records"),
        F.sum("unknown_category_records").alias("unknown_records")
    ).first()

    assert totals.total_records == 1810793
    assert totals.total_respondents == 5026
    assert totals.known_records == 1721558
    assert totals.unknown_records == 89235

    assert (
        totals.known_records + totals.unknown_records
        == totals.total_records
    )

    # Memastikan jumlah catatan setiap kategori
    # sesuai dengan jumlah kategori diketahui per usia

    category_totals = (
        category_preference.groupBy("age_group")
        .agg(
            F.sum("category_purchase_records")
            .alias("calculated_known_records")
        )
    )

    validation = (
        coverage.join(
            category_totals,
            on="age_group",
            how="left"
        )
        .fillna(0, subset=["calculated_known_records"])
        .filter(
            F.col("known_category_records")
            != F.col("calculated_known_records")
        )
        .count()
    )

    assert validation == 0

    
    # 6. MENAMPILKAN HASIL ANALISIS
    

    print("\n===== Q1: CATEGORY COVERAGE BY AGE GROUP =====")

    coverage.orderBy("age_group").show(
        100,
        truncate=False
    )

    print("\n===== Q1: TOP 5 CATEGORIES BY AGE GROUP =====")

    top5 = (
        category_preference.filter(
            (F.col("category_rank") <= 5)
            & (~F.col("small_group"))
        )
        .select(
            "age_group",
            "category_rank",
            "category",
            "category_purchase_records",
            "category_share_pct"
        )
        .orderBy("age_group", "category_rank")
    )

    top5.show(100, truncate=False)

    print("\n===== Q1: VALIDATION SUMMARY =====")
    print(f"Total purchase records : {totals.total_records}")
    print(f"Total respondents      : {totals.total_respondents}")
    print(f"Known category records : {totals.known_records}")
    print(f"Unknown category records: {totals.unknown_records}")
    print(f"Age group mismatches   : {validation}")
    print("Q1 ANALYSIS VALIDATION PASSED")

    
    # 7. MENYIMPAN HASIL KE HDFS
    

    coverage.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/coverage"
    )

    category_preference.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/category_preference"
    )

    print("\n===== Q1: OUTPUT STORAGE =====")
    print(f"Coverage: {OUTPUT_PATH}/coverage")
    print(
        f"Category preference: "
        f"{OUTPUT_PATH}/category_preference"
    )

    print("\nQ1 ANALYSIS COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
