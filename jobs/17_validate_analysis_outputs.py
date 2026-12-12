from decimal import Decimal
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType, BooleanType


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Validate Analysis Parquet Outputs")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi hasil analisis di HDFS
BASE_PATH = (
    "hdfs://namenode:8020/user/hadoop/output/analysis"
)

# Nilai acuan dataset gabungan
EXPECTED_RESPONDENTS = 5026
EXPECTED_RECORDS = 1810793
EXPECTED_UNITS = 1971309
EXPECTED_SPENDING = Decimal("43125629.76")
EXPECTED_KNOWN = 1721558
EXPECTED_UNKNOWN = 89235


# 1. MENDEFINISIKAN TABEL YANG AKAN DIVALIDASI

table_configs = [
    (
        "q1_coverage",
        "q1_age_category/coverage",
        6,
        ["age_group"],
        [
            "total_respondents",
            "total_purchase_records",
            "known_category_records",
            "unknown_category_records",
            "category_coverage_pct"
        ]
    ),
    (
        "q1_category",
        "q1_age_category/category_preference",
        None,
        ["age_group", "category"],
        [
            "category_purchase_records",
            "category_share_pct",
            "category_rank"
        ]
    ),
    (
        "q2_income",
        "q2_income/income_summary",
        7,
        ["income_group"],
        [
            "total_respondents",
            "total_purchase_records",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "median_spending_per_respondent",
            "avg_purchase_frequency",
            "median_purchase_frequency"
        ]
    ),
    (
        "q3_gender",
        "q3_gender/gender_summary",
        4,
        ["gender"],
        [
            "total_respondents",
            "total_purchase_records",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "median_spending_per_respondent",
            "avg_purchase_frequency",
            "median_purchase_frequency",
            "known_category_records",
            "unknown_category_records",
            "category_coverage_pct"
        ]
    ),
    (
        "q3_category",
        "q3_gender/category_preference",
        None,
        ["gender", "category"],
        [
            "category_purchase_records",
            "category_respondents",
            "category_share_pct",
            "category_rank"
        ]
    ),
    (
        "q4_annual",
        "q4_purchase_trends/annual_summary",
        5,
        ["year"],
        [
            "active_respondents",
            "total_purchase_records",
            "total_units",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "avg_purchase_frequency"
        ]
    ),
    (
        "q4_age",
        "q4_purchase_trends/age_trend",
        30,
        ["year", "age_group"],
        [
            "active_respondents",
            "total_purchase_records",
            "total_units",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "avg_purchase_frequency"
        ]
    ),
    (
        "q4_income",
        "q4_purchase_trends/income_trend",
        35,
        ["year", "income_group"],
        [
            "active_respondents",
            "total_purchase_records",
            "total_units",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "avg_purchase_frequency"
        ]
    ),
    (
        "q5_segment",
        "q5_age_income/segment_summary",
        42,
        ["age_group", "income_group"],
        [
            "total_respondents",
            "total_purchase_records",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "avg_purchase_frequency"
        ]
    ),
    (
        "q5_spending",
        "q5_age_income/spending_ranking",
        35,
        ["age_group", "income_group"],
        [
            "spending_rank",
            "total_respondents",
            "avg_spending_per_respondent",
            "median_spending_per_respondent"
        ]
    ),
    (
        "q5_frequency",
        "q5_age_income/frequency_ranking",
        35,
        ["age_group", "income_group"],
        [
            "frequency_rank",
            "total_respondents",
            "avg_purchase_frequency",
            "median_purchase_frequency"
        ]
    ),
    (
        "q6_segment",
        "q6_region_income/segment_summary",
        327,
        ["residence_state", "income_group"],
        [
            "total_respondents",
            "total_purchase_records",
            "total_spending_usd",
            "avg_spending_per_respondent",
            "median_spending_per_respondent",
            "avg_purchase_frequency",
            "known_category_records",
            "unknown_category_records",
            "category_coverage_pct"
        ]
    ),
    (
        "q6_category",
        "q6_region_income/category_preference",
        207796,
        ["residence_state", "income_group", "category"],
        [
            "category_purchase_records",
            "category_respondents",
            "category_share_pct",
            "category_rank",
            "known_category_records",
            "total_respondents"
        ]
    ),
    (
        "q6_spending",
        "q6_region_income/spending_ranking",
        153,
        ["residence_state", "income_group"],
        [
            "spending_rank",
            "total_respondents",
            "avg_spending_per_respondent",
            "median_spending_per_respondent",
            "avg_purchase_frequency"
        ]
    )
]


# 2. MEMBUAT FUNGSI PENDUKUNG VALIDASI

def validate_equal(actual, expected, label):
    assert actual == expected, (
        f"{label}: expected={expected}, actual={actual}"
    )


def validate_sum(df, column, expected, label):
    actual = df.agg(F.sum(column)).first()[0]
    validate_equal(actual, expected, label)


def validate_boolean(df, column, label):
    assert column in df.columns, (
        f"{label}: missing column {column}"
    )

    assert isinstance(
        df.schema[column].dataType,
        BooleanType
    ), f"{label}: {column} must be boolean"

    null_count = df.filter(
        F.col(column).isNull()
    ).count()

    validate_equal(
        null_count,
        0,
        f"{label}: null {column}"
    )


def validate_metrics(df, columns, label):
    checks = []

    for column in columns:
        invalid = (
            F.col(column).isNull()
            | (F.col(column) < 0)
        )

        if column.endswith("_pct"):
            invalid = invalid | (F.col(column) > 100)

        if column.endswith("_rank"):
            invalid = invalid | (F.col(column) < 1)

        checks.append(
            F.count(
                F.when(invalid, 1)
            ).alias(column)
        )

    results = df.agg(*checks).first().asDict()

    for column, count in results.items():
        validate_equal(
            count,
            0,
            f"{label}: invalid {column}"
        )


def validate_purchase_totals(df, label):
    validate_sum(
        df,
        "total_respondents",
        EXPECTED_RESPONDENTS,
        f"{label}: respondents"
    )

    validate_sum(
        df,
        "total_purchase_records",
        EXPECTED_RECORDS,
        f"{label}: records"
    )

    validate_sum(
        df,
        "total_spending_usd",
        EXPECTED_SPENDING,
        f"{label}: spending"
    )


def validate_category_coverage(df, label):
    validate_sum(
        df,
        "known_category_records",
        EXPECTED_KNOWN,
        f"{label}: known records"
    )

    validate_sum(
        df,
        "unknown_category_records",
        EXPECTED_UNKNOWN,
        f"{label}: unknown records"
    )

    mismatches = df.filter(
        F.col("total_purchase_records")
        != (
            F.col("known_category_records")
            + F.col("unknown_category_records")
        )
    ).count()

    validate_equal(
        mismatches,
        0,
        f"{label}: coverage mismatches"
    )


def validate_category_totals(
    category_df,
    summary_df,
    keys,
    label
):
    validate_sum(
        category_df,
        "category_purchase_records",
        EXPECTED_KNOWN,
        f"{label}: known category records"
    )

    unknown_rows = category_df.filter(
        F.col("category") == "Unknown"
    ).count()

    validate_equal(
        unknown_rows,
        0,
        f"{label}: Unknown category rows"
    )

    calculated = category_df.groupBy(*keys).agg(
        F.sum("category_purchase_records")
        .alias("calculated_records")
    )

    expected = summary_df.select(
        *keys,
        F.col("known_category_records")
        .alias("expected_records")
    )

    comparison = expected.join(
        calculated,
        keys,
        "full_outer"
    )

    mismatches = comparison.filter(
        F.coalesce(
            F.col("expected_records"),
            F.lit(0)
        )
        != F.coalesce(
            F.col("calculated_records"),
            F.lit(0)
        )
    ).count()

    validate_equal(
        mismatches,
        0,
        f"{label}: category mismatches"
    )


def validate_ranking_keys(
    summary_df,
    ranking_df,
    keys,
    label
):
    eligible = summary_df.filter(
        F.col("ranking_eligible") == True
    ).select(*keys)

    actual = ranking_df.select(*keys)

    missing = eligible.join(
        actual,
        keys,
        "left_anti"
    ).count()

    unexpected = actual.join(
        eligible,
        keys,
        "left_anti"
    ).count()

    validate_equal(
        missing,
        0,
        f"{label}: missing ranking segments"
    )

    validate_equal(
        unexpected,
        0,
        f"{label}: unexpected ranking segments"
    )


try:

    # 3. MEMBACA DAN MEMVALIDASI SELURUH TABEL PARQUET

    tables = {}
    inventory = []

    for name, path, expected_rows, keys, metrics in table_configs:

        df = spark.read.parquet(
            f"{BASE_PATH}/{path}"
        )

        tables[name] = df

        required_columns = keys + metrics

        missing_columns = [
            column
            for column in required_columns
            if column not in df.columns
        ]

        assert not missing_columns, (
            f"{name}: missing columns {missing_columns}"
        )

        for column in metrics:
            assert isinstance(
                df.schema[column].dataType,
                NumericType
            ), f"{name}: {column} must be numeric"

        null_key = F.lit(False)

        for key in keys:
            null_key = null_key | F.col(key).isNull()

            if df.schema[key].dataType.simpleString() == "string":
                null_key = null_key | (
                    F.trim(F.col(key)) == ""
                )

        stats = df.agg(
            F.count("*").alias("rows"),

            F.countDistinct(*keys)
            .alias("unique_keys"),

            F.count(
                F.when(null_key, 1)
            ).alias("invalid_keys")
        ).first()

        assert stats.rows > 0, (
            f"{name}: empty table"
        )

        if expected_rows is not None:
            validate_equal(
                stats.rows,
                expected_rows,
                f"{name}: row count"
            )

        duplicate_keys = stats.rows - stats.unique_keys

        validate_equal(
            duplicate_keys,
            0,
            f"{name}: duplicate keys"
        )

        validate_equal(
            stats.invalid_keys,
            0,
            f"{name}: invalid keys"
        )

        validate_metrics(df, metrics, name)

        inventory.append((
            name,
            stats.rows,
            len(df.columns),
            duplicate_keys,
            stats.invalid_keys,
            "PASSED"
        ))

        print(f"\nSchema: {name}")
        df.printSchema()

    # 4. MENAMPILKAN INVENTARISASI HASIL PARQUET

    inventory_df = spark.createDataFrame(
        inventory,
        [
            "table_name",
            "row_count",
            "column_count",
            "duplicate_keys",
            "invalid_keys",
            "status"
        ]
    )

    print("\n===== PARQUET TABLE INVENTORY =====")

    inventory_df.show(14, truncate=False)

    validate_equal(
        len(inventory),
        14,
        "Total validated tables"
    )

    # 5. VALIDASI KONSISTENSI Q1

    q1 = tables["q1_coverage"]

    validate_sum(
        q1,
        "total_respondents",
        EXPECTED_RESPONDENTS,
        "Q1: respondents"
    )

    validate_sum(
        q1,
        "total_purchase_records",
        EXPECTED_RECORDS,
        "Q1: records"
    )

    validate_category_coverage(q1, "Q1")

    validate_category_totals(
        tables["q1_category"],
        q1,
        ["age_group"],
        "Q1"
    )

    print("Q1 CONSISTENCY: PASSED")

    # 6. VALIDASI KONSISTENSI Q2

    validate_purchase_totals(
        tables["q2_income"],
        "Q2"
    )

    print("Q2 CONSISTENCY: PASSED")

    # 7. VALIDASI KONSISTENSI Q3

    q3 = tables["q3_gender"]

    validate_purchase_totals(q3, "Q3")
    validate_category_coverage(q3, "Q3")

    validate_category_totals(
        tables["q3_category"],
        q3,
        ["gender"],
        "Q3"
    )

    print("Q3 CONSISTENCY: PASSED")

    # 8. VALIDASI KONSISTENSI Q4

    expected_yearly_records = {
        2018: 225465,
        2019: 266016,
        2020: 409212,
        2021: 467870,
        2022: 442230
    }

    annual = tables["q4_annual"]

    actual_yearly_records = {
        row.year: row.total_purchase_records
        for row in annual.select(
            "year",
            "total_purchase_records"
        ).collect()
    }

    validate_equal(
        actual_yearly_records,
        expected_yearly_records,
        "Q4: annual records"
    )

    for name in [
        "q4_annual",
        "q4_age",
        "q4_income"
    ]:
        df = tables[name]

        validate_sum(
            df,
            "total_purchase_records",
            EXPECTED_RECORDS,
            f"{name}: records"
        )

        validate_sum(
            df,
            "total_units",
            EXPECTED_UNITS,
            f"{name}: units"
        )

        validate_sum(
            df,
            "total_spending_usd",
            EXPECTED_SPENDING,
            f"{name}: spending"
        )

        validate_sum(
            df,
            "active_respondents",
            23254,
            f"{name}: respondent-year rows"
        )

        if name != "q4_annual":
            yearly = df.groupBy("year").agg(
                F.sum("total_purchase_records")
                .alias("total_purchase_records")
            )

            actual = {
                row.year: row.total_purchase_records
                for row in yearly.collect()
            }

            validate_equal(
                actual,
                expected_yearly_records,
                f"{name}: yearly records"
            )

    print("Q4 CONSISTENCY: PASSED")

    # 9. VALIDASI KONSISTENSI Q5

    q5 = tables["q5_segment"]

    validate_purchase_totals(q5, "Q5")

    validate_boolean(
        q5,
        "ranking_eligible",
        "Q5"
    )

    q5_small = q5.filter(
        F.col("total_respondents") < 10
    ).count()

    q5_eligible = q5.filter(
        F.col("ranking_eligible") == True
    ).count()

    validate_equal(q5_small, 4, "Q5: small segments")
    validate_equal(q5_eligible, 35, "Q5: eligible segments")

    invalid_q5_ranking = q5.filter(
        F.col("ranking_eligible")
        & (
            (F.col("total_respondents") < 10)
            | (F.col("income_group") == "Prefer not to say")
        )
    ).count()

    validate_equal(
        invalid_q5_ranking,
        0,
        "Q5: invalid ranking eligibility"
    )

    for name in ["q5_spending", "q5_frequency"]:
        validate_ranking_keys(
            q5,
            tables[name],
            ["age_group", "income_group"],
            name
        )

    print("Q5 CONSISTENCY: PASSED")

    # 10. VALIDASI KONSISTENSI Q6

    q6 = tables["q6_segment"]
    q6_category = tables["q6_category"]

    validate_purchase_totals(q6, "Q6")
    validate_category_coverage(q6, "Q6")

    validate_category_totals(
        q6_category,
        q6,
        ["residence_state", "income_group"],
        "Q6"
    )

    for column in [
        "small_group",
        "income_disclosed",
        "residence_known",
        "ranking_eligible"
    ]:
        validate_boolean(q6, column, "Q6")

    for column in [
        "small_group",
        "small_category",
        "display_eligible"
    ]:
        validate_boolean(
            q6_category,
            column,
            "Q6 category"
        )

    q6_small = q6.filter(
        F.col("small_group") == True
    ).count()

    q6_eligible = q6.filter(
        F.col("ranking_eligible") == True
    ).count()

    q6_display = q6_category.filter(
        F.col("display_eligible") == True
    ).count()

    q6_suppressed_top5 = q6_category.filter(
        (F.col("category_rank") <= 5)
        & (F.col("display_eligible") == False)
    ).count()

    validate_equal(q6_small, 173, "Q6: small segments")
    validate_equal(q6_eligible, 153, "Q6: eligible segments")
    validate_equal(q6_display, 12113, "Q6: display eligible")
    validate_equal(
        q6_suppressed_top5,
        1142,
        "Q6: suppressed top 5"
    )

    invalid_small_group = q6.filter(
        F.col("small_group")
        != (F.col("total_respondents") < 10)
    ).count()

    invalid_small_category = q6_category.filter(
        F.col("small_category")
        != (F.col("category_respondents") < 10)
    ).count()

    invalid_display = q6_category.filter(
        F.col("display_eligible")
        & (
            (F.col("total_respondents") < 10)
            | (F.col("category_respondents") < 10)
            | (F.col("category_respondents") > F.col("total_respondents"))
        )
    ).count()

    validate_equal(
        invalid_small_group,
        0,
        "Q6: invalid small group flag"
    )

    validate_equal(
        invalid_small_category,
        0,
        "Q6: invalid small category flag"
    )

    validate_equal(
        invalid_display,
        0,
        "Q6: invalid display eligibility"
    )

    validate_ranking_keys(
        q6,
        tables["q6_spending"],
        ["residence_state", "income_group"],
        "Q6 spending"
    )

    print("Q6 CONSISTENCY: PASSED")

    # 11. MEMERIKSA PENANDA KELOMPOK KECIL

    print("\n===== SMALL GROUP VALIDATION =====")

    small_group_results = []

    for name, df in tables.items():

        if "small_group" in df.columns:
            validate_boolean(
                df,
                "small_group",
                name
            )

            small_count = df.filter(
                F.col("small_group") == True
            ).count()

            small_group_results.append((
                name,
                "small_group",
                small_count
            ))

    small_group_results.extend([
        ("q5_segment", "respondents < 10", q5_small),
        ("q5_segment", "ranking_eligible", q5_eligible),
        ("q6_segment", "ranking_eligible", q6_eligible),
        ("q6_category", "display_eligible", q6_display),
        ("q6_category", "suppressed_top5", q6_suppressed_top5)
    ])

    spark.createDataFrame(
        small_group_results,
        ["table_name", "indicator", "row_count"]
    ).show(30, truncate=False)

    # 12. MENAMPILKAN RINGKASAN AKHIR VALIDASI

    print("\n===== ANALYSIS OUTPUT VALIDATION SUMMARY =====")

    print(f"Total analysis questions   : 6")
    print(f"Total Parquet tables       : {len(inventory)}")
    print(f"Total validated rows       : {sum(row[1] for row in inventory)}")
    print(f"Successful table checks    : {len(inventory)}")
    print(f"Duplicate aggregate keys   : {sum(row[3] for row in inventory)}")
    print(f"Invalid aggregate keys     : {sum(row[4] for row in inventory)}")

    print(f"Source respondents         : {EXPECTED_RESPONDENTS}")
    print(f"Source purchase records    : {EXPECTED_RECORDS}")
    print(f"Source spending (USD)      : {EXPECTED_SPENDING}")

    print(f"Q5 small segments          : {q5_small}")
    print(f"Q5 ranking eligible        : {q5_eligible}")
    print(f"Q6 small segments          : {q6_small}")
    print(f"Q6 ranking eligible        : {q6_eligible}")
    print(f"Q6 display eligible rows   : {q6_display}")

    print("Q1-Q6 consistency          : PASSED")
    print("Parquet schema validation  : PASSED")
    print("Small group validation     : PASSED")
    print("Source Parquet modified    : NO")

    print("\nALL ANALYSIS PARQUET OUTPUTS VERIFIED")

finally:
    spark.stop()
