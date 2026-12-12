from decimal import Decimal
from pyspark.sql import SparkSession


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Q2 - Spending and Purchase Frequency by Income")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi input dan output HDFS
HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_gabungan"
OUTPUT_PATH = f"{HDFS}/output/analysis/q2_income"

try:
    
    # 1. MEMBACA DATASET GABUNGAN
    
    df = spark.read.parquet(INPUT_PATH).select(
        "survey_response_id",
        "income_group",
        "purchase_value"
    )

    # Membuat temporary view untuk Spark SQL
    df.createOrReplaceTempView("purchase_data")

    
    # 2. AGREGASI TAHAP 1: PER RESPONDEN
    
    respondent_metrics = spark.sql("""
        SELECT
            survey_response_id,
            income_group,
            COUNT(*) AS purchase_frequency,
            SUM(purchase_value) AS respondent_spending
        FROM purchase_data
        GROUP BY
            survey_response_id,
            income_group
    """)

    respondent_metrics.createOrReplaceTempView(
        "respondent_metrics"
    )

    
    # 3. AGREGASI TAHAP 2: PER KELOMPOK PENDAPATAN RUMAH TANGGA
    

    income_summary = spark.sql("""
        SELECT
            income_group,

            COUNT(*) AS total_respondents,

            SUM(purchase_frequency)
                AS total_purchase_records,

            SUM(respondent_spending)
                AS total_spending_usd,

            ROUND(AVG(respondent_spending), 4)
                AS avg_spending_per_respondent,

            ROUND(
                PERCENTILE(respondent_spending, 0.5),
                4
            ) AS median_spending_per_respondent,

            ROUND(AVG(purchase_frequency), 4)
                AS avg_purchase_frequency,

            ROUND(
                PERCENTILE(purchase_frequency, 0.5),
                4
            ) AS median_purchase_frequency,

            CASE
                WHEN COUNT(*) < 10 THEN TRUE
                ELSE FALSE
            END AS small_group

        FROM respondent_metrics
        GROUP BY income_group
    """)

    income_summary.createOrReplaceTempView(
        "income_summary"
    )

    
    # 4. VALIDASI HASIL AGREGASI
    

    respondent_validation = spark.sql("""
        SELECT
            COUNT(*) AS respondent_rows,
            COUNT(DISTINCT survey_response_id)
                AS unique_respondents
        FROM respondent_metrics
    """).first()

    assert respondent_validation.respondent_rows == 5026

    assert respondent_validation.unique_respondents == 5026

    totals = spark.sql("""
        SELECT
            SUM(total_respondents)
                AS total_respondents,

            SUM(total_purchase_records)
                AS total_records,

            SUM(total_spending_usd)
                AS total_spending,

            COUNT(*) AS income_groups,

            SUM(
                CASE WHEN small_group THEN 1 ELSE 0 END
            ) AS small_groups

        FROM income_summary
    """).first()

    assert totals.total_respondents == 5026

    assert totals.total_records == 1810793

    assert totals.total_spending == Decimal("43125629.76")

    # Memeriksa kelompok dengan nilai tidak valid
    invalid_groups = spark.sql("""
        SELECT COUNT(*) AS invalid_groups
        FROM income_summary
        WHERE
            total_respondents <= 0
            OR total_purchase_records <= 0
            OR total_spending_usd <= 0
            OR avg_spending_per_respondent <= 0
            OR median_spending_per_respondent <= 0
            OR avg_purchase_frequency < 1
            OR median_purchase_frequency < 1
    """).first().invalid_groups

    assert invalid_groups == 0

    
    # 5. MENAMPILKAN HASIL ANALISIS


    print("\n===== Q2: INCOME GROUP SUMMARY =====")

    spark.sql("""
        SELECT
            income_group,
            total_respondents,
            total_purchase_records,
            total_spending_usd,
            small_group
        FROM income_summary
        WHERE small_group = FALSE
        ORDER BY income_group
    """).show(100, truncate=False)

    print("\n===== Q2: SPENDING PER RESPONDENT =====")

    spark.sql("""
        SELECT
            income_group,
            total_respondents,
            avg_spending_per_respondent,
            median_spending_per_respondent
        FROM income_summary
        WHERE small_group = FALSE
        ORDER BY income_group
    """).show(100, truncate=False)

    print("\n===== Q2: PURCHASE FREQUENCY PER RESPONDENT =====")

    spark.sql("""
        SELECT
            income_group,
            total_respondents,
            avg_purchase_frequency,
            median_purchase_frequency
        FROM income_summary
        WHERE small_group = FALSE
        ORDER BY income_group
    """).show(100, truncate=False)

    
    # 6. MENAMPILKAN HASIL VALIDASI
   

    print("\n===== Q2: VALIDATION SUMMARY =====")

    print(
        f"Respondent aggregation rows : "
        f"{respondent_validation.respondent_rows}"
    )

    print(
        f"Unique respondents           : "
        f"{respondent_validation.unique_respondents}"
    )

    print(
        f"Total purchase records       : "
        f"{totals.total_records}"
    )

    print(
        f"Total spending (USD)         : "
        f"{totals.total_spending}"
    )

    print(
        f"Income groups                : "
        f"{totals.income_groups}"
    )

    print(
        f"Small income groups          : "
        f"{totals.small_groups}"
    )

    print(
        f"Invalid income groups        : "
        f"{invalid_groups}"
    )

    print("Q2 ANALYSIS VALIDATION PASSED")

    
    # 7. MENYIMPAN HASIL AGREGASI KE HDFS
    

    income_summary.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/income_summary"
    )

    print("\n===== Q2: OUTPUT STORAGE =====")

    print(
        f"Income summary: "
        f"{OUTPUT_PATH}/income_summary"
    )

    print("\nQ2 ANALYSIS COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
