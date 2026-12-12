from decimal import Decimal
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Q3 - Purchase Patterns and Category Preference by Gender")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi input dan output HDFS
HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_gabungan"
OUTPUT_PATH = f"{HDFS}/output/analysis/q3_gender"

try:
    
    # 1. MEMBACA DATASET GABUNGAN
    

    df = spark.read.parquet(INPUT_PATH).select(
        "survey_response_id",
        "gender",
        "category",
        "purchase_value"
    )

    
    # 2. AGREGASI TAHAP 1: PER RESPONDEN
    
    respondent_metrics = (
        df.groupBy("survey_response_id", "gender")
        .agg(
            F.count("*").alias("purchase_frequency"),

            F.sum("purchase_value")
            .alias("respondent_spending"),

            F.count(
                F.when(F.col("category") != "Unknown", 1)
            ).alias("known_category_records"),

            F.count(
                F.when(F.col("category") == "Unknown", 1)
            ).alias("unknown_category_records")
        )
        .cache()
    )

    
    # 3. AGREGASI TAHAP 2: PER GENDER
    
    gender_summary = (
        respondent_metrics.groupBy("gender")
        .agg(
            F.count("*").alias("total_respondents"),

            F.sum("purchase_frequency")
            .alias("total_purchase_records"),

            F.sum("respondent_spending")
            .alias("total_spending_usd"),

            F.round(
                F.avg("respondent_spending"), 4
            ).alias("avg_spending_per_respondent"),

            F.round(
                F.expr("percentile(respondent_spending, 0.5)"),
                4
            ).alias("median_spending_per_respondent"),

            F.round(
                F.avg("purchase_frequency"), 4
            ).alias("avg_purchase_frequency"),

            F.round(
                F.expr("percentile(purchase_frequency, 0.5)"),
                4
            ).alias("median_purchase_frequency"),

            F.sum("known_category_records")
            .alias("known_category_records"),

            F.sum("unknown_category_records")
            .alias("unknown_category_records")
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
        .cache()
    )

    
    # 4. PREFERENSI KATEGORI PRODUK
    

    known_df = df.filter(
        F.col("category") != "Unknown"
    )

    category_counts = (
        known_df.groupBy("gender", "category")
        .agg(
            F.count("*")
            .alias("category_purchase_records"),

            F.countDistinct("survey_response_id")
            .alias("category_respondents")
        )
    )

    ranking_window = (
        Window.partitionBy("gender")
        .orderBy(
            F.desc("category_purchase_records"),
            F.asc("category")
        )
    )

    category_preference = (
        category_counts.join(
            gender_summary.select(
                "gender",
                "total_respondents",
                "known_category_records",
                "small_group"
            ),
            on="gender",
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
        .withColumn(
            "small_category",
            F.col("category_respondents") < 10
        )
        .cache()
    )

    
    # 5. VALIDASI HASIL AGREGASI
    

    respondent_validation = respondent_metrics.agg(
        F.count("*").alias("respondent_rows"),

        F.countDistinct("survey_response_id")
        .alias("unique_respondents")
    ).first()

    assert respondent_validation.respondent_rows == 5026
    assert respondent_validation.unique_respondents == 5026

    totals = gender_summary.agg(
        F.sum("total_respondents")
        .alias("total_respondents"),

        F.sum("total_purchase_records")
        .alias("total_records"),

        F.sum("total_spending_usd")
        .alias("total_spending"),

        F.sum("known_category_records")
        .alias("known_records"),

        F.sum("unknown_category_records")
        .alias("unknown_records"),

        F.count("*").alias("gender_groups")
    ).first()

    assert totals.total_respondents == 5026
    assert totals.total_records == 1810793
    assert totals.total_spending == Decimal("43125629.76")
    assert totals.known_records == 1721558
    assert totals.unknown_records == 89235
    assert totals.gender_groups == 4

    assert (
        totals.known_records + totals.unknown_records
        == totals.total_records
    )

    # Memeriksa jumlah responden per gender
    expected_gender = {
        "Female": 2589,
        "Male": 2310,
        "Other": 116,
        "Prefer not to say": 11
    }

    actual_gender = {
        row["gender"]: row["total_respondents"]
        for row in gender_summary.select(
            "gender",
            "total_respondents"
        ).collect()
    }

    assert actual_gender == expected_gender

    # Memeriksa konsistensi jumlah kategori
    category_totals = (
        category_preference.groupBy("gender")
        .agg(
            F.sum("category_purchase_records")
            .alias("calculated_known_records")
        )
    )

    category_mismatches = (
        gender_summary.join(
            category_totals,
            on="gender",
            how="left"
        )
        .fillna(0, subset=["calculated_known_records"])
        .filter(
            F.col("known_category_records")
            != F.col("calculated_known_records")
        )
        .count()
    )

    assert category_mismatches == 0

    # Memeriksa kelompok dengan nilai tidak valid
    invalid_groups = (
        gender_summary.filter(
            (F.col("total_respondents") <= 0)
            | (F.col("total_purchase_records") <= 0)
            | (F.col("total_spending_usd") <= 0)
            | (F.col("avg_spending_per_respondent") <= 0)
            | (F.col("median_spending_per_respondent") <= 0)
            | (F.col("avg_purchase_frequency") < 1)
            | (F.col("median_purchase_frequency") < 1)
            | (
                F.col("known_category_records")
                + F.col("unknown_category_records")
                != F.col("total_purchase_records")
            )
        )
        .count()
    )

    assert invalid_groups == 0

    
    # 6. MENAMPILKAN HASIL ANALISIS
    

    public_summary = gender_summary.filter(
        ~F.col("small_group")
    )

    print("\n===== Q3: CATEGORY COVERAGE BY GENDER =====")

    public_summary.select(
        "gender",
        "total_respondents",
        "total_purchase_records",
        "known_category_records",
        "unknown_category_records",
        "category_coverage_pct",
        "small_group"
    ).orderBy("gender").show(100, truncate=False)

    print("\n===== Q3: SPENDING PER RESPONDENT =====")

    public_summary.select(
        "gender",
        "total_respondents",
        "total_spending_usd",
        "avg_spending_per_respondent",
        "median_spending_per_respondent"
    ).orderBy("gender").show(100, truncate=False)

    print("\n===== Q3: PURCHASE FREQUENCY PER RESPONDENT =====")

    public_summary.select(
        "gender",
        "total_respondents",
        "avg_purchase_frequency",
        "median_purchase_frequency"
    ).orderBy("gender").show(100, truncate=False)

    print("\n===== Q3: TOP 5 CATEGORIES BY GENDER =====")

    top5 = category_preference.filter(
        (F.col("category_rank") <= 5)
    )

    public_top5 = (
        top5.filter(
            (~F.col("small_group"))
            & (~F.col("small_category"))
        )
        .select(
            "gender",
            "category_rank",
            "category",
            "category_purchase_records",
            "category_respondents",
            "category_share_pct"
        )
        .orderBy("gender", "category_rank")
    )

    public_top5.show(100, truncate=False)

    suppressed_top5 = top5.filter(
        F.col("small_group") | F.col("small_category")
    ).count()

    print(
        f"Top 5 rows suppressed for small groups: "
        f"{suppressed_top5}"
    )

    
    # 7. MENAMPILKAN HASIL VALIDASI
    
    print("\n===== Q3: VALIDATION SUMMARY =====")

    print(
        f"Respondent aggregation rows : "
        f"{respondent_validation.respondent_rows}"
    )

    print(
        f"Unique respondents          : "
        f"{respondent_validation.unique_respondents}"
    )

    print(f"Total purchase records      : {totals.total_records}")
    print(f"Total spending (USD)        : {totals.total_spending}")
    print(f"Known category records      : {totals.known_records}")
    print(f"Unknown category records    : {totals.unknown_records}")
    print(f"Gender groups               : {totals.gender_groups}")
    print(f"Category mismatches         : {category_mismatches}")
    print(f"Invalid gender groups       : {invalid_groups}")
    print("Gender distribution         : MATCHED")

    print("Q3 ANALYSIS VALIDATION PASSED")

    
    # 8. MENYIMPAN HASIL KE HDFS
    

    gender_summary.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/gender_summary"
    )

    category_preference.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/category_preference"
    )

    print("\n===== Q3: OUTPUT STORAGE =====")

    print(f"Gender summary: {OUTPUT_PATH}/gender_summary")

    print(
        f"Category preference: "
        f"{OUTPUT_PATH}/category_preference"
    )

    print("\nQ3 ANALYSIS COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
