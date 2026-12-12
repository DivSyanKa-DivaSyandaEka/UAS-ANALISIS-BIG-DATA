from decimal import Decimal
from pyspark.sql import SparkSession, functions as F


# Inisialisasi Spark Session
spark = (
    SparkSession.builder
    .appName("Q4 - Annual Purchase Trends by Age and Income")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi input dan output HDFS
HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_gabungan"
OUTPUT_PATH = f"{HDFS}/output/analysis/q4_purchase_trends"

try:

    # 1. MEMBACA DATASET GABUNGAN

    df = spark.read.parquet(INPUT_PATH).select(
        "survey_response_id",
        "year",
        "age_group",
        "income_group",
        "quantity",
        "purchase_value"
    )

    # 2. AGREGASI PER RESPONDEN DAN TAHUN

    respondent_year = (
        df.groupBy(
            "survey_response_id",
            "year",
            "age_group",
            "income_group"
        )
        .agg(
            F.count("*").alias("purchase_frequency"),

            F.sum("quantity")
            .alias("respondent_units"),

            F.sum("purchase_value")
            .alias("respondent_spending")
        )
        .cache()
    )

    # Memastikan satu baris untuk setiap responden per tahun
    respondent_validation = respondent_year.agg(
        F.count("*").alias("respondent_year_rows"),

        F.countDistinct(
            "survey_response_id", "year"
        ).alias("unique_respondent_years"),

        F.countDistinct("survey_response_id")
        .alias("unique_respondents")
    ).first()

    assert (
        respondent_validation.respondent_year_rows
        == respondent_validation.unique_respondent_years
    )

    assert respondent_validation.unique_respondents == 5026

    # 3. FUNGSI AGREGASI TREN PEMBELIAN

    def calculate_trend(data, group_columns):

        return (
            data.groupBy(*group_columns)
            .agg(
                F.count("*")
                .alias("active_respondents"),

                F.sum("purchase_frequency")
                .alias("total_purchase_records"),

                F.sum("respondent_units")
                .alias("total_units"),

                F.sum("respondent_spending")
                .alias("total_spending_usd"),

                F.round(
                    F.avg("respondent_spending"), 4
                ).alias("avg_spending_per_respondent"),

                F.round(
                    F.avg("purchase_frequency"), 4
                ).alias("avg_purchase_frequency")
            )
            .withColumn(
                "small_group",
                F.col("active_respondents") < 10
            )
        )

    # 4. MENGHITUNG TREN TAHUNAN KESELURUHAN

    annual_summary = calculate_trend(
        respondent_year,
        ["year"]
    ).cache()

    # 5. MENGHITUNG TREN BERDASARKAN KELOMPOK USIA

    age_trend = calculate_trend(
        respondent_year,
        ["year", "age_group"]
    ).cache()

    # 6. MENGHITUNG TREN BERDASARKAN PENDAPATAN

    income_trend = calculate_trend(
        respondent_year,
        ["year", "income_group"]
    ).cache()

    # 7. VALIDASI TOTAL KESELURUHAN

    totals = annual_summary.agg(
        F.sum("total_purchase_records")
        .alias("total_records"),

        F.sum("total_units")
        .alias("total_units"),

        F.sum("total_spending_usd")
        .alias("total_spending"),

        F.sum("active_respondents")
        .alias("total_respondent_years"),

        F.count("*").alias("total_years")
    ).first()

    assert totals.total_records == 1810793
    assert totals.total_units == 1971309
    assert totals.total_spending == Decimal("43125629.76")
    assert totals.total_years == 5

    assert (
        totals.total_respondent_years
        == respondent_validation.respondent_year_rows
    )

    # Memeriksa jumlah catatan pembelian setiap tahun
    expected_yearly_records = {
        2018: 225465,
        2019: 266016,
        2020: 409212,
        2021: 467870,
        2022: 442230
    }

    actual_yearly_records = {
        row["year"]: row["total_purchase_records"]
        for row in annual_summary.select(
            "year", "total_purchase_records"
        ).collect()
    }

    assert actual_yearly_records == expected_yearly_records

    # 8. VALIDASI KONSISTENSI HASIL ANTARKELOMPOK

    metric_columns = [
        "active_respondents",
        "total_purchase_records",
        "total_units",
        "total_spending_usd"
    ]

    def yearly_totals(data):

        return {
            row["year"]: tuple(
                row[column] for column in metric_columns
            )
            for row in data.groupBy("year")
            .agg(
                *[
                    F.sum(column).alias(column)
                    for column in metric_columns
                ]
            )
            .collect()
        }

    annual_totals = yearly_totals(annual_summary)
    age_totals = yearly_totals(age_trend)
    income_totals = yearly_totals(income_trend)

    age_mismatches = sum(
        annual_totals.get(year) != age_totals.get(year)
        for year in set(annual_totals) | set(age_totals)
    )

    income_mismatches = sum(
        annual_totals.get(year) != income_totals.get(year)
        for year in set(annual_totals) | set(income_totals)
    )

    assert age_mismatches == 0
    assert income_mismatches == 0

    # Memeriksa nilai yang tidak valid
    def count_invalid_groups(data):

        return data.filter(
            (F.col("active_respondents") <= 0)
            | (F.col("total_purchase_records") <= 0)
            | (F.col("total_units") <= 0)
            | (F.col("total_spending_usd") <= 0)
            | (F.col("avg_spending_per_respondent") <= 0)
            | (F.col("avg_purchase_frequency") < 1)
            | (
                F.col("active_respondents")
                > F.col("total_purchase_records")
            )
            | (
                F.col("total_units")
                < F.col("total_purchase_records")
            )
        ).count()

    invalid_groups = (
        count_invalid_groups(annual_summary)
        + count_invalid_groups(age_trend)
        + count_invalid_groups(income_trend)
    )

    assert invalid_groups == 0

    # Menghitung jumlah kelompok dan kelompok kecil
    age_group_rows = age_trend.count()
    income_group_rows = income_trend.count()

    small_age_groups = age_trend.filter(
        F.col("small_group")
    ).count()

    small_income_groups = income_trend.filter(
        F.col("small_group")
    ).count()

    # 9. MENAMPILKAN HASIL TREN PEMBELIAN

    print("\n===== Q4: ANNUAL PURCHASE SUMMARY =====")

    annual_summary.orderBy("year").show(
        100, truncate=False
    )

    print("\n===== Q4: ANNUAL PURCHASE TRENDS BY AGE =====")

    age_trend.filter(
        ~F.col("small_group")
    ).orderBy(
        "year", "age_group"
    ).show(100, truncate=False)

    print("\n===== Q4: ANNUAL PURCHASE TRENDS BY INCOME =====")

    income_trend.filter(
        ~F.col("small_group")
    ).orderBy(
        "year", "income_group"
    ).show(100, truncate=False)

    # 10. MENAMPILKAN HASIL VALIDASI

    print("\n===== Q4: VALIDATION SUMMARY =====")

    print(
        f"Unique respondents       : "
        f"{respondent_validation.unique_respondents}"
    )

    print(
        f"Respondent-year rows     : "
        f"{respondent_validation.respondent_year_rows}"
    )

    print(f"Total purchase records   : {totals.total_records}")
    print(f"Total units              : {totals.total_units}")
    print(f"Total spending (USD)     : {totals.total_spending}")
    print(f"Total years              : {totals.total_years}")
    print("Yearly record counts     : MATCHED")

    print(f"Age-year groups          : {age_group_rows}")
    print(f"Income-year groups       : {income_group_rows}")
    print(f"Small age-year groups    : {small_age_groups}")
    print(f"Small income-year groups : {small_income_groups}")
    print(f"Age trend mismatches     : {age_mismatches}")
    print(f"Income trend mismatches  : {income_mismatches}")
    print(f"Invalid groups           : {invalid_groups}")

    print("Q4 ANALYSIS VALIDATION PASSED")

    # 11. MENYIMPAN HASIL ANALISIS KE HDFS

    annual_summary.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/annual_summary"
    )

    age_trend.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/age_trend"
    )

    income_trend.write.mode("errorifexists").parquet(
        f"{OUTPUT_PATH}/income_trend"
    )

    print("\n===== Q4: OUTPUT STORAGE =====")

    print(f"Annual summary: {OUTPUT_PATH}/annual_summary")
    print(f"Age trend: {OUTPUT_PATH}/age_trend")
    print(f"Income trend: {OUTPUT_PATH}/income_trend")

    print("\nQ4 ANALYSIS COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
