from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# 1. INISIALISASI SPARK SESSION
spark = (
    SparkSession.builder
    .appName("Amazon E-Commerce - Data Preprocessing")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    
    # 2. MEMBACA DATASET DARI HDFS
    raw_path = "hdfs://namenode:8020/user/hadoop/raw"

    purchases = spark.read.csv(
        f"{raw_path}/amazon-purchases.csv",
        header=True,
        inferSchema=False,
        quote='"',
        escape='"'
    )

    survey = spark.read.csv(
        f"{raw_path}/survey.csv",
        header=True,
        inferSchema=False,
        quote='"',
        escape='"'
    )

    purchases_before = purchases.count()
    survey_before = survey.count()

    assert purchases_before == 1850717
    assert survey_before == 5027


    # 3. FILTERING PERIODE PEMBELIAN 2018-2022

    print("\n" + "=" * 60)
    print("FILTERING PERIODE PEMBELIAN")
    print("=" * 60)

    purchases_dated = purchases.withColumn(
        "_order_date",
        F.expr("try_cast(trim(`Order Date`) AS DATE)")
    )

    invalid_dates = purchases_dated.filter(
        F.col("_order_date").isNull()
    ).count()

    assert invalid_dates == 0, "Terdapat tanggal tidak valid"

    purchases_filtered = purchases_dated.filter(
        F.col("_order_date").between(
            "2018-01-01",
            "2022-12-31"
        )
    )

    filtered_count = purchases_filtered.count()

    excluded_count = purchases_before - filtered_count

    print("Periode analisis  : 2018-2022")
    print("Baris sebelum    :", purchases_before)
    print("Baris sesudah    :", filtered_count)
    print("Baris dikeluarkan:", excluded_count)
    print("Data dipertahankan:",
          f"{filtered_count / purchases_before * 100:.2f}%")

    print("\nDistribusi tahun setelah filtering:")

    purchases_filtered.groupBy(
        F.year("_order_date").alias("year")
    ).count().orderBy("year").show(truncate=False)

    assert filtered_count == 1810793
    assert excluded_count == 39924


    # 4. PEMERIKSAAN KUALITAS SETELAH FILTERING
    def is_missing(column_name):

        value = F.col(column_name)

        return (
            value.isNull()
            | value.rlike(r"(?U)^\s*$")
            | (F.upper(F.trim(value)) == "NULL")
        )

    print("\n" + "=" * 60)
    print("KUALITAS DATA SETELAH FILTERING")
    print("=" * 60)

    filtered_missing = purchases_filtered.agg(
        *[
            F.count(
                F.when(is_missing(column), 1)
            ).alias(column)
            for column in purchases.columns
        ]
    ).first().asDict()

    print("\nMissing values:")

    for column, count in filtered_missing.items():
        print(f"{column:25s}: {count}")

    filtered_unique = purchases_filtered.select(
        *purchases.columns
    ).distinct().count()

    filtered_duplicates = (
        filtered_count - filtered_unique
    )

    print("\nTotal baris       :", filtered_count)
    print("Baris unik        :", filtered_unique)
    print("Baris identik lebih:", filtered_duplicates)
    print("Persentase        :",
          f"{filtered_duplicates / filtered_count * 100:.2f}%")

    print("Catatan: baris identik tidak dihapus.")


    # 5. FUNGSI NORMALISASI TEKS

    def normalize_text(column_name, replacement=None):

        return F.when(
            is_missing(column_name),
            F.lit(replacement).cast("string")
        ).otherwise(
            F.trim(F.col(column_name))
        )


    # 6. CLEANING DATA PEMBELIAN

    print("\n" + "=" * 60)
    print("CLEANING DATA PEMBELIAN")
    print("=" * 60)

    quantity_number = F.expr(
        "try_cast(trim(`Quantity`) AS DOUBLE)"
    )

    purchases_clean = purchases_filtered.select(

        F.col("_order_date").alias("order_date"),

        F.expr(
            "try_cast(trim(`Purchase Price Per Unit`) "
            "AS DECIMAL(12,2))"
        ).alias("unit_price"),

        F.when(
            quantity_number.isNotNull()
            & (~F.isnan(quantity_number))
            & (quantity_number % 1 == 0)
            & (quantity_number >= 1)
            & (quantity_number <= 2147483647),
            quantity_number.cast("int")
        ).alias("quantity"),

        normalize_text(
            "Shipping Address State",
            "Unknown"
        ).alias("shipping_state"),

        normalize_text(
            "Title"
        ).alias("product_title"),

        normalize_text(
            "ASIN/ISBN (Product Code)"
        ).alias("product_code"),

        normalize_text(
            "Category",
            "Unknown"
        ).alias("category"),

        F.col(
            "Survey ResponseID"
        ).alias("survey_response_id")
    )

    print("\n[1] SKEMA DATA PEMBELIAN SETELAH CLEANING")

    purchases_clean.printSchema()


    # 7. VALIDASI CLEANING DATA PEMBELIAN

    purchase_quality = purchases_clean.agg(

        F.count("*").alias("total_rows"),

        F.count(
            F.when(
                F.col("order_date").isNull(), 1
            )
        ).alias("invalid_date"),

        F.count(
            F.when(
                F.col("unit_price").isNull()
                | (F.col("unit_price") <= 0), 1
            )
        ).alias("invalid_price"),

        F.count(
            F.when(
                F.col("quantity").isNull()
                | (F.col("quantity") <= 0), 1
            )
        ).alias("invalid_quantity"),

        F.count(
            F.when(
                F.col("category") == "Unknown", 1
            )
        ).alias("unknown_category"),

        F.count(
            F.when(
                F.col("shipping_state") == "Unknown", 1
            )
        ).alias("unknown_shipping_state"),

        F.count(
            F.when(
                F.col("product_title").isNull(), 1
            )
        ).alias("missing_title"),

        F.count(
            F.when(
                F.col("product_code").isNull(), 1
            )
        ).alias("missing_product_code"),

        F.count(
            F.when(
                is_missing("survey_response_id"), 1
            )
        ).alias("missing_response_id"),

        F.count(
            F.when(
                is_missing("category"), 1
            )
        ).alias("missing_category"),

        F.count(
            F.when(
                is_missing("shipping_state"), 1
            )
        ).alias("missing_shipping_state"),

        F.min("order_date").alias("min_date"),
        F.max("order_date").alias("max_date")

    ).first().asDict()

    purchases_after = purchase_quality["total_rows"]

    print("\n[2] HASIL CLEANING DATA PEMBELIAN")

    for column, value in purchase_quality.items():
        print(f"{column:25s}: {value}")


    # 8. CLEANING DAN SELEKSI DATA SURVEI

    print("\n" + "=" * 60)
    print("CLEANING DATA SURVEI")
    print("=" * 60)

    survey_columns = {
        "Q-demos-age": "age_group",
        "Q-demos-income": "income_group",
        "Q-demos-gender": "gender",
        "Q-demos-state": "residence_state",
        "Q-demos-education": "education_level",
        "Q-amazon-use-howmany": "account_users",
        "Q-amazon-use-hh-size": "household_size",
        "Q-amazon-use-how-oft": "reported_purchase_frequency"
    }

    survey_clean = survey.select(

        F.col("Survey ResponseID").alias(
            "survey_response_id"
        ),

        *[
            normalize_text(original).alias(new)
            for original, new in survey_columns.items()
        ]
    )

    print("\n[1] SKEMA DATA SURVEI SETELAH CLEANING")

    survey_clean.printSchema()


    # 9. VALIDASI CLEANING DATA SURVEI

    survey_after = survey_clean.count()

    survey_unique_ids = survey_clean.select(
        "survey_response_id"
    ).distinct().count()

    survey_missing = survey_clean.agg(
        *[
            F.count(
                F.when(is_missing(column), 1)
            ).alias(column)
            for column in survey_clean.columns
        ]
    ).first().asDict()

    print("\n[2] MISSING VALUES DATA SURVEI")

    for column, count in survey_missing.items():
        print(f"{column:30s}: {count}")

    print("\n[3] VALIDASI ID SURVEI")

    print("Total baris :", survey_after)
    print("ID unik     :", survey_unique_ids)
    print("ID berlebih :", survey_after - survey_unique_ids)

    assert survey_unique_ids == survey_after
    assert all(
        count == 0 for count in survey_missing.values()
    )

    # 10. VALIDASI JOIN KEY SETELAH FILTERING

    print("\n" + "=" * 60)
    print("VALIDASI JOIN KEY SETELAH FILTERING")
    print("=" * 60)

    key = "survey_response_id"

    purchase_keys = purchases_clean.select(
        key
    ).distinct()

    survey_keys = survey_clean.select(key)

    active_respondents = purchase_keys.count()

    unmatched_ids = purchase_keys.join(
        F.broadcast(survey_keys),
        on=key,
        how="left_anti"
    ).count()

    inactive_respondents = survey_keys.join(
        F.broadcast(purchase_keys),
        on=key,
        how="left_anti"
    ).count()

    print("ID unik pembelian        :", active_respondents)
    print("ID unik survei           :", survey_unique_ids)
    print("ID pembelian tidak cocok :", unmatched_ids)
    print("Responden tanpa pembelian:",
          inactive_respondents)

    assert unmatched_ids == 0

    assert (
        active_respondents + inactive_respondents
        == survey_after
    )


    # 11. PEMERIKSAAN DEMOGRAFI TAMBAHAN

    # Responden yang memiliki catatan pembelian 2018-2022
    survey_active = survey_clean.join(
        F.broadcast(purchase_keys),
        on=key,
        how="left_semi"
    )

    print("\n" + "=" * 60)
    print("DISTRIBUSI GENDER RESPONDEN AKTIF 2018-2022")
    print("=" * 60)

    survey_active.groupBy("gender").count().withColumn(
        "percentage",
        F.round(
            F.col("count") / active_respondents * 100,
            2
        )
    ).orderBy(
        F.desc("count")
    ).show(100, truncate=False)

    print("\n" + "=" * 60)
    print("DISTRIBUSI WILAYAH RESPONDEN AKTIF 2018-2022")
    print("=" * 60)

    state_distribution = survey_active.groupBy(
        "residence_state"
    ).count()

    print("Jumlah kategori wilayah:",
          state_distribution.count())

    print("\nTop 10 wilayah berdasarkan jumlah responden:")

    state_distribution.orderBy(
        F.desc("count"),
        F.asc("residence_state")
    ).show(10, truncate=False)

    print("Kelompok wilayah dengan responden kurang dari 10:",
          state_distribution.filter(
              F.col("count") < 10
          ).count())


    # 12. VALIDASI SEBELUM DAN SESUDAH PREPROCESSING

    print("\n" + "=" * 60)
    print("VALIDASI SEBELUM DAN SESUDAH PREPROCESSING")
    print("=" * 60)

    comparison = [
        (
            "Data Pembelian",
            purchases_before,
            purchases_after,
            purchases_before - purchases_after,
            len(purchases.columns),
            len(purchases_clean.columns)
        ),
        (
            "Data Survei",
            survey_before,
            survey_after,
            survey_before - survey_after,
            len(survey.columns),
            len(survey_clean.columns)
        )
    ]

    comparison_df = spark.createDataFrame(
        comparison,
        [
            "Dataset",
            "Rows_Before",
            "Rows_After",
            "Rows_Excluded",
            "Cols_Before",
            "Cols_After"
        ]
    )

    comparison_df.show(truncate=False)

    # Validasi dimensi
    assert purchases_after == 1810793
    assert survey_after == 5027
    assert len(purchases_clean.columns) == 8
    assert len(survey_clean.columns) == 9

    # Memastikan cleaning tidak menghapus baris tambahan
    assert purchases_after == filtered_count

    # Validasi nilai penting
    assert purchase_quality["invalid_date"] == 0
    assert purchase_quality["invalid_price"] == 0
    assert purchase_quality["invalid_quantity"] == 0
    assert purchase_quality["missing_response_id"] == 0
    assert purchase_quality["missing_category"] == 0
    assert purchase_quality["missing_shipping_state"] == 0

    # Validasi missing value yang sengaja dipertahankan
    assert (
        purchase_quality["missing_title"]
        == filtered_missing["Title"]
    )

    assert (
        purchase_quality["missing_product_code"]
        == filtered_missing["ASIN/ISBN (Product Code)"]
    )

    print("\nValidasi filtering periode : BERHASIL")
    print("Validasi jumlah baris      : BERHASIL")
    print("Validasi tipe dan nilai    : BERHASIL")
    print("Validasi ID survei         : BERHASIL")
    print("Validasi kecocokan ID      : BERHASIL")
    print("Tidak ada penghapusan baris tambahan.")

    print("\n" + "=" * 60)
    print("DATA CLEANING COMPLETED")
    print("=" * 60)


    # 13. FEATURE ENGINEERING

    print("\n" + "=" * 60)
    print("FEATURE ENGINEERING")
    print("=" * 60)

    purchases_featured = (
        purchases_clean

        .withColumn(
            "year",
            F.year("order_date")
        )

        .withColumn(
            "month",
            F.month("order_date")
        )

        .withColumn(
            "purchase_value",
            (
                F.col("unit_price")
                * F.col("quantity")
            ).cast("decimal(23,2)")
        )
    )

    print("\n[1] SKEMA SETELAH FEATURE ENGINEERING")

    purchases_featured.printSchema()

    print("\n[2] CONTOH HASIL FEATURE ENGINEERING")

    purchases_featured.select(
        "order_date",
        "unit_price",
        "quantity",
        "year",
        "month",
        "purchase_value"
    ).show(10, truncate=False)


    # 14. VALIDASI FEATURE ENGINEERING

    feature_quality = purchases_featured.agg(

        F.count("*").alias("total_rows"),

        F.count(
            F.when(
                F.col("year").isNull()
                | (~F.col("year").between(2018, 2022)),
                1
            )
        ).alias("invalid_year"),

        F.count(
            F.when(
                F.col("month").isNull()
                | (~F.col("month").between(1, 12)),
                1
            )
        ).alias("invalid_month"),

        F.count(
            F.when(
                F.col("purchase_value").isNull()
                | (F.col("purchase_value") <= 0),
                1
            )
        ).alias("invalid_purchase_value"),

        F.count(
            F.when(
                F.col("purchase_value")
                != (
                    F.col("unit_price")
                    * F.col("quantity")
                ),
                1
            )
        ).alias("incorrect_purchase_value"),

        F.min("purchase_value").alias("min_purchase_value"),

        F.max("purchase_value").alias("max_purchase_value"),

        F.avg("purchase_value").alias("avg_purchase_value"),

        F.sum("purchase_value").alias("total_purchase_value"),

        F.sum("quantity").alias("total_quantity")

    ).first().asDict()

    print("\n[3] VALIDASI ATRIBUT BARU")

    for column, value in feature_quality.items():
        print(f"{column:30s}: {value}")

    # Memastikan tidak ada perubahan jumlah baris
    assert feature_quality["total_rows"] == purchases_after

    # Memastikan jumlah atribut bertambah tiga
    assert len(purchases_featured.columns) == 11

    # Memastikan seluruh atribut baru valid
    assert feature_quality["invalid_year"] == 0
    assert feature_quality["invalid_month"] == 0
    assert feature_quality["invalid_purchase_value"] == 0
    assert feature_quality["incorrect_purchase_value"] == 0

    print("\nJumlah kolom sebelum:",
          len(purchases_clean.columns))

    print("Jumlah kolom sesudah:",
          len(purchases_featured.columns))

    print("Validasi atribut baru: BERHASIL")

    print("\n" + "=" * 60)
    print("FEATURE ENGINEERING COMPLETED")
    print("=" * 60)


    # 15. MENYIMPAN DATA BERSIH KE HDFS

    print("\n" + "=" * 60)
    print("PENYIMPANAN DATA BERSIH KE HDFS")
    print("=" * 60)

    clean_path = "hdfs://namenode:8020/user/hadoop/clean"

    purchases_output = f"{clean_path}/purchases"
    survey_output = f"{clean_path}/survey"

    # Menyimpan data pembelian
    purchases_featured.write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(purchases_output)

    print("\nData pembelian berhasil disimpan:")
    print(purchases_output)

    # Menyimpan data survei
    survey_clean.write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(survey_output)

    print("\nData survei berhasil disimpan:")
    print(survey_output)


    # 16. VALIDASI DATA PARQUET DI HDFS

    print("\n" + "=" * 60)
    print("VALIDASI DATA PARQUET DI HDFS")
    print("=" * 60)

    saved_purchases = spark.read.parquet(
        purchases_output
    )

    saved_survey = spark.read.parquet(
        survey_output
    )

    # Validasi data pembelian
    saved_purchase_summary = saved_purchases.agg(

        F.count("*").alias("total_rows"),

        F.countDistinct(
            "survey_response_id"
        ).alias("unique_respondents"),

        F.sum(
            "purchase_value"
        ).alias("total_purchase_value"),

        F.sum(
            "quantity"
        ).alias("total_quantity")

    ).first().asDict()

    # Validasi data survei
    saved_survey_count = saved_survey.count()

    saved_survey_unique = saved_survey.select(
        "survey_response_id"
    ).distinct().count()

    print("\n[1] DATA PEMBELIAN PARQUET")

    print("Jumlah baris:",
          saved_purchase_summary["total_rows"])

    print("Jumlah kolom:",
          len(saved_purchases.columns))

    print("Responden unik:",
          saved_purchase_summary["unique_respondents"])

    print("Total nilai pembelian:",
          saved_purchase_summary["total_purchase_value"])

    print("Total quantity:",
          saved_purchase_summary["total_quantity"])

    print("\n[2] DATA SURVEI PARQUET")

    print("Jumlah baris:", saved_survey_count)

    print("Jumlah kolom:",
          len(saved_survey.columns))

    print("ID unik:", saved_survey_unique)

    # Memastikan dimensi data tidak berubah
    assert saved_purchase_summary["total_rows"] == 1810793
    assert len(saved_purchases.columns) == 11

    assert saved_survey_count == 5027
    assert len(saved_survey.columns) == 9

    # Memastikan jumlah ID unik tidak berubah
    assert (
        saved_purchase_summary["unique_respondents"]
        == active_respondents
    )

    assert saved_survey_unique == saved_survey_count

    # Memastikan tipe data tidak berubah
    assert saved_purchases.dtypes == purchases_featured.dtypes
    assert saved_survey.dtypes == survey_clean.dtypes

    # Memastikan total nilai tidak berubah
    assert (
        saved_purchase_summary["total_purchase_value"]
        == feature_quality["total_purchase_value"]
    )

    assert (
        saved_purchase_summary["total_quantity"]
        == feature_quality["total_quantity"]
    )

    print("\nValidasi jumlah baris : BERHASIL")
    print("Validasi jumlah kolom : BERHASIL")
    print("Validasi ID responden : BERHASIL")
    print("Validasi tipe data    : BERHASIL")
    print("Validasi total nilai  : BERHASIL")
    print("Validasi quantity     : BERHASIL")

    print("\n" + "=" * 60)
    print("PREPROCESSING AND PARQUET STORAGE COMPLETED")
    print("=" * 60)



finally:
    spark.stop()
