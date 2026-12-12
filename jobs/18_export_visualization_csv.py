from pyspark.sql import SparkSession, functions as F


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Export Visualization CSV")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi dataset dan hasil analisis di HDFS
INPUT_PATH = (
    "hdfs://namenode:8020/user/hadoop/clean/data_gabungan"
)

ANALYSIS_PATH = (
    "hdfs://namenode:8020/user/hadoop/output/analysis"
)

OUTPUT_PATH = (
    "hdfs://namenode:8020/user/hadoop/output/visualization"
)

MIN_RESPONDENTS = 10


# 1. MEMBUAT FUNGSI PENDUKUNG

def read_analysis(path):
    return spark.read.parquet(
        f"{ANALYSIS_PATH}/{path}"
    )


def eligible_groups(df):
    return df.filter(
        F.col("small_group") == False
    )


def validate_equal(actual, expected, label):
    assert actual == expected, (
        f"{label}: expected={expected}, actual={actual}"
    )


try:

    # 2. MEMERIKSA LOKASI OUTPUT

    output_dir = spark._jvm.org.apache.hadoop.fs.Path(
        OUTPUT_PATH
    )

    filesystem = output_dir.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    assert not filesystem.exists(output_dir), (
        "Visualization output already exists. "
        "Check the output directory before exporting."
    )

    # 3. MENYIAPKAN HASIL EKSPOR Q1

    q1_coverage = eligible_groups(
        read_analysis("q1_age_category/coverage")
    )

    q1_candidates = eligible_groups(
        read_analysis("q1_age_category/category_preference")
    ).filter(
        F.col("category_rank") <= 5
    )

    q1_keys = q1_candidates.select(
        "age_group",
        "category"
    )

    # Menghitung responden unik untuk kategori Top 5
    q1_source = spark.read.parquet(
        INPUT_PATH
    ).select(
        "survey_response_id",
        "age_group",
        "category"
    )

    q1_category_counts = (
        q1_source
        .filter(F.col("category") != "Unknown")
        .join(
            F.broadcast(q1_keys),
            ["age_group", "category"],
            "inner"
        )
        .groupBy("age_group", "category")
        .agg(
            F.countDistinct("survey_response_id")
            .alias("category_respondents"),

            F.count("*")
            .alias("source_category_records")
        )
    )

    q1_checked = q1_candidates.join(
        q1_category_counts,
        ["age_group", "category"],
        "left"
    )

    validate_equal(
        q1_checked.count(),
        30,
        "Q1: category candidates"
    )

    q1_mismatches = q1_checked.filter(
        F.col("category_respondents").isNull()
        | (
            F.col("category_purchase_records")
            != F.col("source_category_records")
        )
    ).count()

    validate_equal(
        q1_mismatches,
        0,
        "Q1: category record mismatches"
    )

    q1_category = (
        q1_checked
        .filter(
            F.col("category_respondents")
            >= MIN_RESPONDENTS
        )
        .drop("source_category_records")
    )

    q1_export_rows = q1_category.count()

    print("\n===== Q1: CATEGORY ELIGIBILITY =====")
    print("Category candidates    : 30")
    print(f"Eligible categories    : {q1_export_rows}")
    print(f"Suppressed categories  : {30 - q1_export_rows}")
    print(f"Category mismatches    : {q1_mismatches}")


    # 4. MENYIAPKAN HASIL EKSPOR Q2

    q2_income = eligible_groups(
        read_analysis("q2_income/income_summary")
    )


    # 5. MENYIAPKAN HASIL EKSPOR Q3

    q3_gender = eligible_groups(
        read_analysis("q3_gender/gender_summary")
    )

    q3_category = (
        eligible_groups(
            read_analysis("q3_gender/category_preference")
        )
        .filter(
            (F.col("category_rank") <= 5)
            & (F.col("small_category") == False)
            & (
                F.col("category_respondents")
                >= MIN_RESPONDENTS
            )
        )
    )


    # 6. MENYIAPKAN HASIL EKSPOR Q4

    q4_annual = eligible_groups(
        read_analysis(
            "q4_purchase_trends/annual_summary"
        )
    )

    q4_age = eligible_groups(
        read_analysis(
            "q4_purchase_trends/age_trend"
        )
    )

    q4_income = eligible_groups(
        read_analysis(
            "q4_purchase_trends/income_trend"
        )
    )


    # 7. MENYIAPKAN HASIL EKSPOR Q5

    q5_segment = (
        eligible_groups(
            read_analysis(
                "q5_age_income/segment_summary"
            )
        )
        .drop("spending_rank", "frequency_rank")
    )

    q5_spending = read_analysis(
        "q5_age_income/spending_ranking"
    ).filter(
        (F.col("spending_rank") <= 10)
        & (
            F.col("total_respondents")
            >= MIN_RESPONDENTS
        )
        & (
            F.col("income_group")
            != "Prefer not to say"
        )
    )

    q5_frequency = read_analysis(
        "q5_age_income/frequency_ranking"
    ).filter(
        (F.col("frequency_rank") <= 10)
        & (
            F.col("total_respondents")
            >= MIN_RESPONDENTS
        )
        & (
            F.col("income_group")
            != "Prefer not to say"
        )
    )


    # 8. MENYIAPKAN HASIL EKSPOR Q6

    q6_segment = eligible_groups(
        read_analysis(
            "q6_region_income/segment_summary"
        )
    ).filter(
        F.col("residence_known") == True
    )

    q6_spending = read_analysis(
        "q6_region_income/spending_ranking"
    ).filter(
        (F.col("spending_rank") <= 10)
        & (
            F.col("total_respondents")
            >= MIN_RESPONDENTS
        )
        & (
            F.col("income_group")
            != "Prefer not to say"
        )
    )

    # Memilih lima segmen terbesar berdasarkan responden
    q6_largest_segments = (
        q6_segment
        .filter(
            F.col("ranking_eligible") == True
        )
        .orderBy(
            F.desc("total_respondents"),
            F.asc("residence_state"),
            F.asc("income_group")
        )
        .limit(5)
    )

    q6_category = (
        read_analysis(
            "q6_region_income/category_preference"
        )
        .filter(
            (F.col("category_rank") <= 5)
            & (F.col("display_eligible") == True)
            & (F.col("small_group") == False)
            & (F.col("small_category") == False)
            & (
                F.col("category_respondents")
                >= MIN_RESPONDENTS
            )
        )
        .join(
            F.broadcast(
                q6_largest_segments.select(
                    "residence_state",
                    "income_group"
                )
            ),
            ["residence_state", "income_group"],
            "inner"
        )
    )

    print("\n===== Q6: SELECTED LARGEST SEGMENTS =====")

    q6_largest_segments.select(
        "residence_state",
        "income_group",
        "total_respondents",
        "category_coverage_pct"
    ).orderBy(
        F.desc("total_respondents"),
        F.asc("residence_state"),
        F.asc("income_group")
    ).show(5, truncate=False)


    # 9. MENDEFINISIKAN FILE CSV

    export_configs = [
        (
            "q1_age_coverage",
            q1_coverage,
            6,
            ["age_group"]
        ),
        (
            "q1_age_category_top5",
            q1_category,
            q1_export_rows,
            ["age_group", "category_rank"]
        ),
        (
            "q2_income_summary",
            q2_income,
            7,
            ["income_group"]
        ),
        (
            "q3_gender_summary",
            q3_gender,
            4,
            ["gender"]
        ),
        (
            "q3_gender_category_top5",
            q3_category,
            15,
            ["gender", "category_rank"]
        ),
        (
            "q4_annual_summary",
            q4_annual,
            5,
            ["year"]
        ),
        (
            "q4_age_trend",
            q4_age,
            30,
            ["year", "age_group"]
        ),
        (
            "q4_income_trend",
            q4_income,
            35,
            ["year", "income_group"]
        ),
        (
            "q5_segment_summary",
            q5_segment,
            38,
            ["age_group", "income_group"]
        ),
        (
            "q5_spending_top10",
            q5_spending,
            10,
            ["spending_rank"]
        ),
        (
            "q5_frequency_top10",
            q5_frequency,
            10,
            ["frequency_rank"]
        ),
        (
            "q6_segment_summary",
            q6_segment,
            154,
            ["residence_state", "income_group"]
        ),
        (
            "q6_category_top5",
            q6_category,
            25,
            [
                "residence_state",
                "income_group",
                "category_rank"
            ]
        ),
        (
            "q6_spending_top10",
            q6_spending,
            10,
            ["spending_rank"]
        )
    ]


    # 10. MEMVALIDASI HASIL SEBELUM EKSPOR

    forbidden_columns = {
        "survey_response_id",
        "order_date",
        "product_title",
        "product_code",
        "shipping_state",
        "unit_price",
        "quantity",
        "purchase_value"
    }

    inventory = []

    for name, df, expected_rows, sort_columns in export_configs:

        actual_rows = df.count()

        validate_equal(
            actual_rows,
            expected_rows,
            f"{name}: row count"
        )

        assert actual_rows > 0, (
            f"{name}: empty export"
        )

        assert not forbidden_columns.intersection(
            df.columns
        ), f"{name}: forbidden individual columns"

        # Memeriksa batas minimum responden
        respondent_column = (
            "active_respondents"
            if "active_respondents" in df.columns
            else "total_respondents"
        )

        invalid_groups = df.filter(
            F.col(respondent_column).isNull()
            | (
                F.col(respondent_column)
                < MIN_RESPONDENTS
            )
        ).count()

        validate_equal(
            invalid_groups,
            0,
            f"{name}: small groups"
        )

        if "category_respondents" in df.columns:

            invalid_categories = df.filter(
                F.col("category_respondents").isNull()
                | (
                    F.col("category_respondents")
                    < MIN_RESPONDENTS
                )
            ).count()

            validate_equal(
                invalid_categories,
                0,
                f"{name}: small categories"
            )

        if "category" in df.columns:

            unknown_categories = df.filter(
                F.col("category") == "Unknown"
            ).count()

            validate_equal(
                unknown_categories,
                0,
                f"{name}: Unknown categories"
            )

        inventory.append((
            name,
            actual_rows,
            len(df.columns),
            "PASSED"
        ))

    total_rows = sum(
        row[1] for row in inventory
    )

    validate_equal(
        len(inventory),
        14,
        "Total CSV outputs"
    )

    assert total_rows <= 379, (
        f"Export exceeds maximum rows: {total_rows}"
    )

    print("\n===== CSV EXPORT INVENTORY =====")

    spark.createDataFrame(
        inventory,
        [
            "csv_name",
            "row_count",
            "column_count",
            "validation"
        ]
    ).show(14, truncate=False)

    print("\n===== PRE-EXPORT VALIDATION =====")
    print("Individual purchase columns : NONE")
    print("Individual respondent IDs   : NONE")
    print("Small groups                : 0")
    print("Small categories            : 0")
    print("Unknown product categories  : 0")
    print("PRE-EXPORT VALIDATION PASSED")


    # 11. MENYIMPAN HASIL CSV KE HDFS

    exported_count = 0

    print("\n===== CSV EXPORT STORAGE =====")

    for name, df, expected_rows, sort_columns in export_configs:

        destination = f"{OUTPUT_PATH}/{name}"

        (
            df.coalesce(1)
            .sortWithinPartitions(*sort_columns)
            .write
            .mode("errorifexists")
            .option("header", "true")
            .option("encoding", "UTF-8")
            .csv(destination)
        )

        exported_count += 1

        print(
            f"{name}: EXPORTED "
            f"({expected_rows} rows)"
        )

    validate_equal(
        exported_count,
        14,
        "Successfully exported tables"
    )


    # 12. MENAMPILKAN RINGKASAN AKHIR

    print("\n===== CSV EXPORT SUMMARY =====")

    print("Total analysis questions    : 6")
    print("Source Parquet tables       : 14")
    print(f"Exported CSV datasets       : {exported_count}")
    print(f"Total exported rows         : {total_rows}")
    print(f"Minimum respondents         : {MIN_RESPONDENTS}")
    print("Individual records exported : 0")
    print("Pre-export validation       : PASSED")
    print("Source Parquet modified     : NO")
    print(f"Output location             : {OUTPUT_PATH}")

    print("\nALL VISUALIZATION CSV OUTPUTS EXPORTED")

finally:
    spark.stop()
