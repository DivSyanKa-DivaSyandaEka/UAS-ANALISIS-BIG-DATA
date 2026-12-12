from decimal import Decimal
from pyspark.sql import SparkSession


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Q6 - Purchase Patterns by Region and Income")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi input dan output HDFS
HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_gabungan"
OUTPUT_PATH = f"{HDFS}/output/analysis/q6_region_income"

try:

    # 1. MEMBACA DATASET GABUNGAN

    df = spark.read.parquet(INPUT_PATH).select(
        "survey_response_id",
        "residence_state",
        "income_group",
        "category",
        "purchase_value"
    )

    df.createOrReplaceTempView("purchase_data")

    # 2. AGREGASI TAHAP 1: PER RESPONDEN

    respondent_metrics = spark.sql("""
        SELECT
            survey_response_id,
            residence_state,
            income_group,

            COUNT(*) AS purchase_frequency,

            SUM(purchase_value)
                AS respondent_spending,

            SUM(
                CASE
                    WHEN category <> 'Unknown'
                    THEN 1 ELSE 0
                END
            ) AS known_records,

            SUM(
                CASE
                    WHEN category = 'Unknown'
                    THEN 1 ELSE 0
                END
            ) AS unknown_records

        FROM purchase_data

        GROUP BY
            survey_response_id,
            residence_state,
            income_group
    """).cache()

    respondent_metrics.createOrReplaceTempView(
        "respondent_metrics"
    )

    # Memastikan satu baris untuk setiap responden
    respondent_validation = spark.sql("""
        SELECT
            COUNT(*) AS respondent_rows,

            COUNT(DISTINCT survey_response_id)
                AS unique_respondents,

            COUNT(DISTINCT residence_state)
                AS residence_groups,

            COUNT(DISTINCT income_group)
                AS income_groups

        FROM respondent_metrics
    """).first()

    assert respondent_validation.respondent_rows == 5026
    assert respondent_validation.unique_respondents == 5026
    assert respondent_validation.residence_groups == 52
    assert respondent_validation.income_groups == 7

    # 3. AGREGASI TAHAP 2: PER WILAYAH DAN PENDAPATAN

    segment_metrics = spark.sql("""
        SELECT
            residence_state,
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

            SUM(known_records)
                AS known_category_records,

            SUM(unknown_records)
                AS unknown_category_records,

            CASE
                WHEN COUNT(*) < 10 THEN TRUE
                ELSE FALSE
            END AS small_group,

            CASE
                WHEN income_group = 'Prefer not to say'
                THEN FALSE ELSE TRUE
            END AS income_disclosed,

            CASE
                WHEN residence_state IN (
                    'Unknown', 'Prefer not to say'
                )
                THEN FALSE ELSE TRUE
            END AS residence_known

        FROM respondent_metrics

        GROUP BY
            residence_state,
            income_group
    """).cache()

    segment_metrics.createOrReplaceTempView(
        "segment_metrics"
    )

    # 4. MEMBUAT RINGKASAN SEGMEN

    segment_summary = spark.sql("""
        SELECT
            residence_state,
            income_group,
            total_respondents,
            total_purchase_records,
            total_spending_usd,

            ROUND(avg_spending_raw, 4)
                AS avg_spending_per_respondent,

            ROUND(median_spending_raw, 4)
                AS median_spending_per_respondent,

            ROUND(avg_frequency_raw, 4)
                AS avg_purchase_frequency,

            known_category_records,
            unknown_category_records,

            ROUND(
                100.0 * known_category_records
                / total_purchase_records, 4
            ) AS category_coverage_pct,

            small_group,
            income_disclosed,
            residence_known,

            CASE
                WHEN small_group = FALSE
                    AND income_disclosed = TRUE
                    AND residence_known = TRUE
                THEN TRUE ELSE FALSE
            END AS ranking_eligible

        FROM segment_metrics
    """).cache()

    segment_summary.createOrReplaceTempView(
        "segment_summary"
    )

    # 5. MENGHITUNG PERINGKAT PENGELUARAN

    spending_ranking = spark.sql("""
        SELECT
            RANK() OVER (
                ORDER BY avg_spending_raw DESC
            ) AS spending_rank,

            residence_state,
            income_group,
            total_respondents,
            total_purchase_records,
            total_spending_usd,

            ROUND(avg_spending_raw, 4)
                AS avg_spending_per_respondent,

            ROUND(median_spending_raw, 4)
                AS median_spending_per_respondent,

            ROUND(avg_frequency_raw, 4)
                AS avg_purchase_frequency

        FROM segment_metrics

        WHERE
            small_group = FALSE
            AND income_disclosed = TRUE
            AND residence_known = TRUE
    """).cache()

    spending_ranking.createOrReplaceTempView(
        "spending_ranking"
    )

    # 6. AGREGASI KATEGORI PRODUK

    category_metrics = spark.sql("""
        SELECT
            residence_state,
            income_group,
            category,

            COUNT(*) AS category_purchase_records,

            COUNT(DISTINCT survey_response_id)
                AS category_respondents

        FROM purchase_data

        WHERE category <> 'Unknown'

        GROUP BY
            residence_state,
            income_group,
            category
    """).cache()

    category_metrics.createOrReplaceTempView(
        "category_metrics"
    )

    # 7. MENGHITUNG PROPORSI DAN PERINGKAT KATEGORI

    category_preference = spark.sql("""
        SELECT
            c.residence_state,
            c.income_group,
            c.category,

            s.total_respondents,
            s.known_category_records,
            s.category_coverage_pct,

            c.category_purchase_records,
            c.category_respondents,

            ROUND(
                100.0 * c.category_purchase_records
                / s.known_category_records, 4
            ) AS category_share_pct,

            ROW_NUMBER() OVER (
                PARTITION BY
                    c.residence_state,
                    c.income_group
                ORDER BY
                    c.category_purchase_records DESC,
                    c.category ASC
            ) AS category_rank,

            s.small_group,
            s.income_disclosed,
            s.residence_known,

            CASE
                WHEN c.category_respondents < 10
                THEN TRUE ELSE FALSE
            END AS small_category,

            CASE
                WHEN s.small_group = FALSE
                    AND c.category_respondents >= 10
                    AND s.residence_known = TRUE
                THEN TRUE ELSE FALSE
            END AS display_eligible

        FROM category_metrics c

        INNER JOIN segment_summary s
            ON c.residence_state = s.residence_state
            AND c.income_group = s.income_group
    """).cache()

    category_preference.createOrReplaceTempView(
        "category_preference"
    )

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

            SUM(known_category_records)
                AS known_records,

            SUM(unknown_category_records)
                AS unknown_records,

            SUM(
                CASE WHEN small_group
                THEN 1 ELSE 0 END
            ) AS small_segments,

            SUM(
                CASE WHEN NOT income_disclosed
                THEN 1 ELSE 0 END
            ) AS undisclosed_income_segments,

            SUM(
                CASE WHEN NOT income_disclosed
                THEN total_respondents ELSE 0 END
            ) AS undisclosed_income_respondents,

            SUM(
                CASE WHEN NOT residence_known
                THEN 1 ELSE 0 END
            ) AS unknown_residence_segments,

            SUM(
                CASE WHEN ranking_eligible
                THEN 1 ELSE 0 END
            ) AS eligible_segments

        FROM segment_summary
    """).first()

    assert totals.total_respondents == 5026
    assert totals.total_records == 1810793
    assert totals.total_spending == Decimal("43125629.76")
    assert totals.known_records == 1721558
    assert totals.unknown_records == 89235
    assert totals.undisclosed_income_respondents == 76

    assert (
        totals.known_records + totals.unknown_records
        == totals.total_records
    )

    assert 1 <= totals.total_segments <= 364
    assert totals.eligible_segments > 0

    # 9. VALIDASI KONSISTENSI KATEGORI PER SEGMEN

    category_mismatches = spark.sql("""
        WITH category_totals AS (
            SELECT
                residence_state,
                income_group,

                SUM(category_purchase_records)
                    AS calculated_known_records

            FROM category_preference

            GROUP BY residence_state, income_group
        )

        SELECT COUNT(*) AS mismatches

        FROM segment_summary s

        LEFT JOIN category_totals c
            ON s.residence_state = c.residence_state
            AND s.income_group = c.income_group

        WHERE
            s.known_category_records
                <> COALESCE(c.calculated_known_records, 0)

            OR s.total_purchase_records
                <> (
                    s.known_category_records
                    + s.unknown_category_records
                )
    """).first().mismatches

    assert category_mismatches == 0

    category_validation = spark.sql("""
        SELECT
            COUNT(*) AS category_rows,

            SUM(category_purchase_records)
                AS category_records,

            SUM(
                CASE WHEN display_eligible
                THEN 1 ELSE 0 END
            ) AS display_eligible_rows,

            SUM(
                CASE
                    WHEN category_rank <= 5
                        AND display_eligible = FALSE
                    THEN 1 ELSE 0
                END
            ) AS suppressed_top5_rows

        FROM category_preference
    """).first()

    assert category_validation.category_records == 1721558

    # 10. VALIDASI NILAI DAN PERINGKAT

    invalid_segments = spark.sql("""
        SELECT COUNT(*) AS invalid_segments

        FROM segment_summary

        WHERE
            total_respondents <= 0
            OR total_purchase_records < total_respondents
            OR total_spending_usd <= 0
            OR avg_spending_per_respondent <= 0
            OR median_spending_per_respondent <= 0
            OR avg_purchase_frequency < 1
            OR category_coverage_pct < 0
            OR category_coverage_pct > 100
            OR avg_spending_per_respondent IS NULL
            OR median_spending_per_respondent IS NULL
            OR category_coverage_pct IS NULL
    """).first().invalid_segments

    invalid_categories = spark.sql("""
        SELECT COUNT(*) AS invalid_categories

        FROM category_preference

        WHERE
            category = 'Unknown'
            OR category_purchase_records <= 0
            OR category_respondents <= 0
            OR category_respondents > total_respondents
            OR category_respondents > category_purchase_records
            OR category_purchase_records > known_category_records
            OR category_share_pct < 0
            OR category_share_pct > 100
            OR category_share_pct IS NULL
            OR category_rank < 1
    """).first().invalid_categories

    assert invalid_segments == 0
    assert invalid_categories == 0

    ranking_validation = spark.sql("""
        SELECT
            COUNT(*) AS ranking_rows,
            MIN(spending_rank) AS minimum_rank

        FROM spending_ranking
    """).first()

    assert ranking_validation.ranking_rows == totals.eligible_segments
    assert ranking_validation.minimum_rank == 1

    # 11. MENAMPILKAN RINGKASAN SEGMEN

    print("\n===== Q6: TOP 10 SEGMENTS BY RESPONDENTS =====")

    spark.sql("""
        SELECT
            residence_state,
            income_group,
            total_respondents,
            total_purchase_records,
            total_spending_usd,
            avg_spending_per_respondent,
            category_coverage_pct

        FROM segment_summary

        WHERE ranking_eligible = TRUE

        ORDER BY
            total_respondents DESC,
            residence_state,
            income_group

        LIMIT 10
    """).show(10, truncate=False)

    # Menampilkan pendapatan yang tidak diungkapkan secara terpisah
    print("\n===== Q6: UNDISCLOSED INCOME SEGMENTS =====")

    spark.sql("""
        SELECT
            residence_state,
            income_group,
            total_respondents,
            avg_spending_per_respondent,
            category_coverage_pct

        FROM segment_summary

        WHERE
            income_disclosed = FALSE
            AND small_group = FALSE
            AND residence_known = TRUE

        ORDER BY
            total_respondents DESC,
            residence_state

        LIMIT 10
    """).show(10, truncate=False)

    # 12. MENAMPILKAN TOP 10 PERINGKAT PENGELUARAN

    print("\n===== Q6: TOP 10 SEGMENTS BY AVERAGE SPENDING =====")

    spark.sql("""
        SELECT
            spending_rank,
            residence_state,
            income_group,
            total_respondents,
            avg_spending_per_respondent,
            median_spending_per_respondent,
            avg_purchase_frequency

        FROM spending_ranking

        WHERE spending_rank <= 10

        ORDER BY
            spending_rank,
            residence_state,
            income_group
    """).show(364, truncate=False)

    # 13. MENAMPILKAN PREFERENSI KATEGORI PRODUK

    print("\n===== Q6: TOP 5 CATEGORIES IN 5 LARGEST SEGMENTS =====")

    spark.sql("""
        WITH largest_segments AS (
            SELECT
                residence_state,
                income_group,
                total_respondents

            FROM segment_summary

            WHERE ranking_eligible = TRUE

            ORDER BY
                total_respondents DESC,
                residence_state,
                income_group

            LIMIT 5
        )

        SELECT
            c.residence_state,
            c.income_group,
            c.category_rank,
            c.category,
            c.category_purchase_records,
            c.category_respondents,
            c.category_share_pct

        FROM category_preference c

        INNER JOIN largest_segments s
            ON c.residence_state = s.residence_state
            AND c.income_group = s.income_group

        WHERE
            c.category_rank <= 5
            AND c.display_eligible = TRUE

        ORDER BY
            s.total_respondents DESC,
            c.residence_state,
            c.income_group,
            c.category_rank
    """).show(25, truncate=False)

    # 14. MENAMPILKAN HASIL VALIDASI

    print("\n===== Q6: VALIDATION SUMMARY =====")

    print(f"Respondent aggregation rows : {respondent_validation.respondent_rows}")
    print(f"Unique respondents          : {respondent_validation.unique_respondents}")
    print(f"Residence groups            : {respondent_validation.residence_groups}")
    print(f"Income groups               : {respondent_validation.income_groups}")

    print(f"Total purchase records      : {totals.total_records}")
    print(f"Total spending (USD)        : {totals.total_spending}")
    print(f"Known category records      : {totals.known_records}")
    print(f"Unknown category records    : {totals.unknown_records}")

    print(f"Total segments              : {totals.total_segments}")
    print(f"Small segments              : {totals.small_segments}")
    print(f"Undisclosed income segments : {totals.undisclosed_income_segments}")
    print(f"Undisclosed income respondents: {totals.undisclosed_income_respondents}")
    print(f"Unknown residence segments  : {totals.unknown_residence_segments}")
    print(f"Ranking eligible segments   : {totals.eligible_segments}")
    print(f"Spending ranking rows       : {ranking_validation.ranking_rows}")

    print(f"Category preference rows    : {category_validation.category_rows}")
    print(f"Display eligible categories : {category_validation.display_eligible_rows}")
    print(f"Suppressed top 5 rows       : {category_validation.suppressed_top5_rows}")

    print(f"Category mismatches         : {category_mismatches}")
    print(f"Invalid segments            : {invalid_segments}")
    print(f"Invalid categories          : {invalid_categories}")

    print("Q6 ANALYSIS VALIDATION PASSED")

    # 15. MENYIMPAN HASIL ANALISIS KE HDFS

    segment_summary.coalesce(1).write.mode(
        "errorifexists"
    ).parquet(
        f"{OUTPUT_PATH}/segment_summary"
    )

    category_preference.write.mode(
        "errorifexists"
    ).parquet(
        f"{OUTPUT_PATH}/category_preference"
    )

    spending_ranking.coalesce(1).write.mode(
        "errorifexists"
    ).parquet(
        f"{OUTPUT_PATH}/spending_ranking"
    )

    print("\n===== Q6: OUTPUT STORAGE =====")

    print(f"Segment summary: {OUTPUT_PATH}/segment_summary")
    print(f"Category preference: {OUTPUT_PATH}/category_preference")
    print(f"Spending ranking: {OUTPUT_PATH}/spending_ranking")

    print("\nQ6 ANALYSIS COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
