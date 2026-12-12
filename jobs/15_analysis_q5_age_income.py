from decimal import Decimal
from pyspark.sql import SparkSession


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Q5 - Consumer Segmentation by Age and Income")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi input dan output HDFS
HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_gabungan"
OUTPUT_PATH = f"{HDFS}/output/analysis/q5_age_income"

try:

    # 1. MEMBACA DATASET GABUNGAN

    df = spark.read.parquet(INPUT_PATH).select(
        "survey_response_id",
        "age_group",
        "income_group",
        "purchase_value"
    )

    df.createOrReplaceTempView("purchase_data")

    # 2. AGREGASI TAHAP 1: PER RESPONDEN

    respondent_metrics = spark.sql("""
        SELECT
            survey_response_id,
            age_group,
            income_group,
            COUNT(*) AS purchase_frequency,
            SUM(purchase_value) AS respondent_spending
        FROM purchase_data
        GROUP BY
            survey_response_id,
            age_group,
            income_group
    """).cache()

    respondent_metrics.createOrReplaceTempView(
        "respondent_metrics"
    )

    # Memastikan setiap responden hanya memiliki satu baris
    respondent_validation = spark.sql("""
        SELECT
            COUNT(*) AS respondent_rows,
            COUNT(DISTINCT survey_response_id)
                AS unique_respondents
        FROM respondent_metrics
    """).first()

    assert respondent_validation.respondent_rows == 5026
    assert respondent_validation.unique_respondents == 5026

    # 3. AGREGASI TAHAP 2: PER KOMBINASI USIA DAN PENDAPATAN

    segment_metrics = spark.sql("""
        SELECT
            age_group,
            income_group,

            COUNT(*) AS total_respondents,

            SUM(purchase_frequency)
                AS total_purchase_records,

            SUM(respondent_spending)
                AS total_spending_usd,

            AVG(respondent_spending)
                AS avg_spending_raw,

            PERCENTILE(respondent_spending, 0.5)
                AS median_spending_raw,

            AVG(purchase_frequency)
                AS avg_frequency_raw,

            PERCENTILE(purchase_frequency, 0.5)
                AS median_frequency_raw,

            CASE
                WHEN COUNT(*) < 10 THEN TRUE
                ELSE FALSE
            END AS small_group,

            CASE
                WHEN income_group = 'Prefer not to say'
                    THEN FALSE
                ELSE TRUE
            END AS income_disclosed

        FROM respondent_metrics
        GROUP BY age_group, income_group
    """).cache()

    segment_metrics.createOrReplaceTempView(
        "segment_metrics"
    )

    # 4. MENGHITUNG PERINGKAT SETIAP SEGMEN

    segment_ranks = spark.sql("""
        SELECT
            age_group,
            income_group,

            RANK() OVER (
                ORDER BY avg_spending_raw DESC
            ) AS spending_rank,

            RANK() OVER (
                ORDER BY avg_frequency_raw DESC
            ) AS frequency_rank

        FROM segment_metrics
        WHERE
            small_group = FALSE
            AND income_disclosed = TRUE
    """)

    segment_ranks.createOrReplaceTempView(
        "segment_ranks"
    )

    # 5. MENGGABUNGKAN RINGKASAN DAN PERINGKAT

    segment_summary = spark.sql("""
        SELECT
            s.age_group,
            s.income_group,
            s.total_respondents,
            s.total_purchase_records,
            s.total_spending_usd,

            ROUND(s.avg_spending_raw, 4)
                AS avg_spending_per_respondent,

            ROUND(s.median_spending_raw, 4)
                AS median_spending_per_respondent,

            ROUND(s.avg_frequency_raw, 4)
                AS avg_purchase_frequency,

            ROUND(s.median_frequency_raw, 4)
                AS median_purchase_frequency,

            s.small_group,
            s.income_disclosed,

            CASE
                WHEN s.small_group = FALSE
                    AND s.income_disclosed = TRUE
                THEN TRUE
                ELSE FALSE
            END AS ranking_eligible,

            r.spending_rank,
            r.frequency_rank

        FROM segment_metrics s

        LEFT JOIN segment_ranks r
            ON s.age_group = r.age_group
            AND s.income_group = r.income_group
    """).cache()

    segment_summary.createOrReplaceTempView(
        "segment_summary"
    )

    # 6. MEMBUAT HASIL PERINGKAT PENGELUARAN

    spending_ranking = spark.sql("""
        SELECT
            spending_rank,
            age_group,
            income_group,
            total_respondents,
            avg_spending_per_respondent,
            median_spending_per_respondent,
            avg_purchase_frequency

        FROM segment_summary
        WHERE ranking_eligible = TRUE

        ORDER BY
            spending_rank,
            age_group,
            income_group
    """)

    # 7. MEMBUAT HASIL PERINGKAT FREKUENSI

    frequency_ranking = spark.sql("""
        SELECT
            frequency_rank,
            age_group,
            income_group,
            total_respondents,
            avg_purchase_frequency,
            median_purchase_frequency,
            avg_spending_per_respondent

        FROM segment_summary
        WHERE ranking_eligible = TRUE

        ORDER BY
            frequency_rank,
            age_group,
            income_group
    """)

    # 8. VALIDASI TOTAL HASIL AGREGASI

    totals = spark.sql("""
        SELECT
            COUNT(*) AS total_segments,

            SUM(total_respondents)
                AS total_respondents,

            SUM(total_purchase_records)
                AS total_records,

            SUM(total_spending_usd)
                AS total_spending,

            SUM(
                CASE WHEN small_group THEN 1 ELSE 0 END
            ) AS small_segments,

            SUM(
                CASE
                    WHEN income_disclosed = FALSE
                    THEN 1 ELSE 0
                END
            ) AS undisclosed_income_segments,

            SUM(
                CASE
                    WHEN income_disclosed = FALSE
                    THEN total_respondents ELSE 0
                END
            ) AS undisclosed_income_respondents,

            SUM(
                CASE
                    WHEN ranking_eligible
                    THEN 1 ELSE 0
                END
            ) AS eligible_segments

        FROM segment_summary
    """).first()

    assert totals.total_respondents == 5026
    assert totals.total_records == 1810793

    assert (
        totals.total_spending
        == Decimal("43125629.76")
    )

    assert totals.undisclosed_income_respondents == 76
    assert 1 <= totals.total_segments <= 42
    assert 1 <= totals.eligible_segments <= 36

    # 9. VALIDASI KELOMPOK DAN PERINGKAT

    invalid_segments = spark.sql("""
        SELECT COUNT(*) AS invalid_segments

        FROM segment_summary

        WHERE
            total_respondents <= 0
            OR total_purchase_records <= 0
            OR total_spending_usd <= 0
            OR avg_spending_per_respondent <= 0
            OR median_spending_per_respondent <= 0
            OR avg_purchase_frequency < 1
            OR median_purchase_frequency < 1
            OR total_purchase_records < total_respondents
            OR avg_spending_per_respondent IS NULL
            OR median_spending_per_respondent IS NULL
            OR avg_purchase_frequency IS NULL
            OR median_purchase_frequency IS NULL
    """).first().invalid_segments

    assert invalid_segments == 0

    ranking_mismatches = spark.sql("""
        SELECT COUNT(*) AS ranking_mismatches

        FROM segment_summary

        WHERE
            (
                ranking_eligible = TRUE
                AND (
                    spending_rank IS NULL
                    OR frequency_rank IS NULL
                    OR spending_rank < 1
                    OR frequency_rank < 1
                )
            )
            OR
            (
                ranking_eligible = FALSE
                AND (
                    spending_rank IS NOT NULL
                    OR frequency_rank IS NOT NULL
                )
            )
    """).first().ranking_mismatches

    assert ranking_mismatches == 0

    spending_rank_rows = spending_ranking.count()
    frequency_rank_rows = frequency_ranking.count()

    assert spending_rank_rows == totals.eligible_segments
    assert frequency_rank_rows == totals.eligible_segments

    # Memastikan kedua peringkat dimulai dari peringkat 1
    minimum_ranks = spark.sql("""
        SELECT
            MIN(spending_rank) AS min_spending_rank,
            MIN(frequency_rank) AS min_frequency_rank

        FROM segment_summary
        WHERE ranking_eligible = TRUE
    """).first()

    assert minimum_ranks.min_spending_rank == 1
    assert minimum_ranks.min_frequency_rank == 1

    # 10. MENAMPILKAN RINGKASAN SEGMEN

    print("\n===== Q5: AGE AND INCOME SEGMENT SUMMARY =====")

    spark.sql("""
        SELECT
            age_group,
            income_group,
            total_respondents,
            total_purchase_records,
            total_spending_usd,
            avg_spending_per_respondent,
            avg_purchase_frequency,
            ranking_eligible

        FROM segment_summary
        WHERE small_group = FALSE

        ORDER BY age_group, income_group
    """).show(100, truncate=False)

    # 11. MENAMPILKAN TOP 10 PERINGKAT PENGELUARAN

    print("\n===== Q5: TOP 10 SEGMENTS BY AVERAGE SPENDING =====")

    spending_ranking.filter(
        "spending_rank <= 10"
    ).orderBy(
        "spending_rank",
        "age_group",
        "income_group"
    ).show(100, truncate=False)

    # 12. MENAMPILKAN TOP 10 PERINGKAT FREKUENSI

    print("\n===== Q5: TOP 10 SEGMENTS BY PURCHASE FREQUENCY =====")

    frequency_ranking.filter(
        "frequency_rank <= 10"
    ).orderBy(
        "frequency_rank",
        "age_group",
        "income_group"
    ).show(100, truncate=False)

    # 13. MENAMPILKAN HASIL VALIDASI

    print("\n===== Q5: VALIDATION SUMMARY =====")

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
    print(f"Total segments              : {totals.total_segments}")
    print(f"Small segments              : {totals.small_segments}")

    print(
        f"Undisclosed income segments : "
        f"{totals.undisclosed_income_segments}"
    )

    print(
        f"Undisclosed income respondents: "
        f"{totals.undisclosed_income_respondents}"
    )

    print(f"Ranking eligible segments   : {totals.eligible_segments}")
    print(f"Spending ranking rows       : {spending_rank_rows}")
    print(f"Frequency ranking rows      : {frequency_rank_rows}")
    print(f"Invalid segments            : {invalid_segments}")
    print(f"Ranking mismatches          : {ranking_mismatches}")

    print("Q5 ANALYSIS VALIDATION PASSED")

    # 14. MENYIMPAN HASIL ANALISIS KE HDFS

    segment_summary.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/segment_summary"
    )

    spending_ranking.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/spending_ranking"
    )

    frequency_ranking.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/frequency_ranking"
    )

    print("\n===== Q5: OUTPUT STORAGE =====")

    print(f"Segment summary: {OUTPUT_PATH}/segment_summary")

    print(
        f"Spending ranking: "
        f"{OUTPUT_PATH}/spending_ranking"
    )

    print(
        f"Frequency ranking: "
        f"{OUTPUT_PATH}/frequency_ranking"
    )

    print("\nQ5 ANALYSIS COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
