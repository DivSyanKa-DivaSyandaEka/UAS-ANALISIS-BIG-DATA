from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. INISIALISASI SPARK SESSION

spark = (
    SparkSession.builder
    .appName("Amazon E-Commerce - Exploratory Data Analysis")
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

    
    # 3. PEMERIKSAAN SKEMA DATA PEMBELIAN
    
    print("\n" + "=" * 60)
    print("1. SKEMA DATA PEMBELIAN")
    print("=" * 60)

    purchases.printSchema()

    
    # 4. PEMERIKSAAN SKEMA DATA SURVEI
    
    print("\n" + "=" * 60)
    print("2. SKEMA DATA SURVEI")
    print("=" * 60)

    survey.printSchema()

    
    # 5. PEMERIKSAAN DIMENSI DATASET
    

    purchases_count = purchases.count()
    survey_count = survey.count()

    print("\n" + "=" * 60)
    print("3. DIMENSI DATASET")
    print("=" * 60)

    print("Data Pembelian")
    print("Jumlah baris :", f"{purchases_count:,}")
    print("Jumlah kolom :", len(purchases.columns))

    print("\nData Survei")
    print("Jumlah baris :", f"{survey_count:,}")
    print("Jumlah kolom :", len(survey.columns))

    # Validasi jumlah baris dan kolom
    assert purchases_count == 1850717
    assert len(purchases.columns) == 8

    assert survey_count == 5027
    assert len(survey.columns) == 23

    print("\nValidasi dimensi dataset: BERHASIL")

    
    # 6. MENAMPILKAN CONTOH DATA
    

    print("\n" + "=" * 60)
    print("4. CONTOH DATA PEMBELIAN")
    print("=" * 60)

    purchases.select(
        "Order Date",
        "Purchase Price Per Unit",
        "Quantity",
        "Category"
    ).show(5, truncate=False)

    print("\n" + "=" * 60)
    print("5. CONTOH DATA SURVEI")
    print("=" * 60)

    survey.select(
        "Q-demos-age",
        "Q-demos-education"
    ).show(5, truncate=False)



    # 7. PEMERIKSAAN MISSING VALUES

    def check_missing_values(df, total_rows, dataset_name):

        print("\n" + "=" * 60)
        print("MISSING VALUES - " + dataset_name)
        print("=" * 60)

        expressions = []

        for column in df.columns:

            value = F.col(column)

            # Nilai null sebenarnya
            expressions.append(
                F.sum(
                    F.when(value.isNull(), 1).otherwise(0)
                ).alias(f"{column}_null")
            )

            # Teks kosong atau hanya berisi whitespace
            expressions.append(
                F.sum(
                    F.when(
                        value.rlike(r"(?U)^\s*$"), 1
                    ).otherwise(0)
                ).alias(f"{column}_blank")
            )

            # Nilai berupa teks NULL
            expressions.append(
                F.sum(
                    F.when(
                        F.upper(F.trim(value)) == "NULL", 1
                    ).otherwise(0)
                ).alias(f"{column}_literal_null")
            )

        result = df.agg(*expressions).first().asDict()

        summary = []

        for column in df.columns:

            null_count = result[f"{column}_null"]
            blank_count = result[f"{column}_blank"]
            literal_null = result[f"{column}_literal_null"]

            total_missing = (
                null_count + blank_count + literal_null
            )

            percentage = (
                total_missing / total_rows
            ) * 100

            summary.append((
                column,
                null_count,
                blank_count,
                literal_null,
                total_missing,
                round(percentage, 2)
            ))

        missing_df = spark.createDataFrame(
            summary,
            [
                "Attribute",
                "Null",
                "Blank",
                "Literal_NULL",
                "Total_Missing",
                "Missing_Pct"
            ]
        )

        missing_df.orderBy(
            F.desc("Total_Missing")
        ).show(len(df.columns), truncate=False)


    # Pemeriksaan data pembelian
    check_missing_values(
        purchases,
        purchases_count,
        "DATA PEMBELIAN"
    )

    # Pemeriksaan data survei
    check_missing_values(
        survey,
        survey_count,
        "DATA SURVEI"
    )

    # 8. PEMERIKSAAN DATA DUPLIKAT

    print("\n" + "=" * 60)
    print("PEMERIKSAAN DATA DUPLIKAT")
    print("=" * 60)

    # Menghitung baris unik
    purchases_unique = purchases.distinct().count()
    survey_unique = survey.distinct().count()

    # Menghitung kelebihan baris identik
    purchases_duplicates = (
        purchases_count - purchases_unique
    )

    survey_duplicates = (
        survey_count - survey_unique
    )

    duplicate_summary = [
        (
            "Data Pembelian",
            purchases_count,
            purchases_unique,
            purchases_duplicates,
            round(
                purchases_duplicates
                / purchases_count * 100, 2
            )
        ),
        (
            "Data Survei",
            survey_count,
            survey_unique,
            survey_duplicates,
            round(
                survey_duplicates
                / survey_count * 100, 2
            )
        )
    ]

    duplicate_df = spark.createDataFrame(
        duplicate_summary,
        [
            "Dataset",
            "Total_Rows",
            "Unique_Rows",
            "Duplicate_Rows",
            "Duplicate_Pct"
        ]
    )

    duplicate_df.show(truncate=False)

    print("\nCatatan:")
    print("Data duplikat belum dihapus.")
    print("Penghapusan memerlukan pemeriksaan lanjutan.")


    
    # 9. PEMERIKSAAN FORMAT DAN RENTANG NILAI

    print("\n" + "=" * 60)
    print("PEMERIKSAAN FORMAT DAN RENTANG NILAI")
    print("=" * 60)

    # Membuat DataFrame sementara untuk pemeriksaan
    inspection = purchases.select(

        # Pemeriksaan format tanggal
        F.when(
            F.trim(F.col("Order Date")).rlike(
                r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
            ),
            F.expr("try_cast(trim(`Order Date`) AS DATE)")
        ).alias("order_date"),

        # Pemeriksaan format harga
        F.expr(
            "try_cast(trim(`Purchase Price Per Unit`) AS DOUBLE)"
        ).alias("unit_price"),

        # Pemeriksaan format jumlah pembelian
        F.expr(
            "try_cast(trim(`Quantity`) AS DOUBLE)"
        ).alias("quantity")
    )

    # Menangani NaN dan infinity untuk pemeriksaan numerik
    for column in ["unit_price", "quantity"]:

        value = F.col(column)

        inspection = inspection.withColumn(
            column,
            F.when(
                value.isNotNull()
                & (~F.isnan(value))
                & (F.abs(value) != float("inf")),
                value
            )
        )

    # Menghitung jumlah nilai berdasarkan kondisi
    quality = inspection.agg(

        # Pemeriksaan tanggal
        F.count(
            F.when(F.col("order_date").isNull(), 1)
        ).alias("invalid_date"),

        F.min("order_date").alias("min_date"),
        F.max("order_date").alias("max_date"),

        # Pemeriksaan harga
        F.count(
            F.when(F.col("unit_price").isNull(), 1)
        ).alias("invalid_price"),

        F.count(
            F.when(F.col("unit_price") < 0, 1)
        ).alias("negative_price"),

        F.count(
            F.when(F.col("unit_price") == 0, 1)
        ).alias("zero_price"),

        # Pemeriksaan quantity
        F.count(
            F.when(F.col("quantity").isNull(), 1)
        ).alias("invalid_quantity"),

        F.count(
            F.when(F.col("quantity") < 0, 1)
        ).alias("negative_quantity"),

        F.count(
            F.when(F.col("quantity") == 0, 1)
        ).alias("zero_quantity"),

        F.count(
            F.when(
                F.col("quantity") % 1 != 0, 1
            )
        ).alias("fractional_quantity")

    ).first().asDict()

    # Menampilkan hasil pemeriksaan tanggal
    print("\n[1] PEMERIKSAAN TANGGAL PEMBELIAN")
    print("Tanggal tidak valid :", quality["invalid_date"])
    print("Tanggal paling awal :", quality["min_date"])
    print("Tanggal paling akhir:", quality["max_date"])

    # Menampilkan hasil pemeriksaan harga
    print("\n[2] PEMERIKSAAN HARGA PER UNIT")
    print("Harga tidak valid :", quality["invalid_price"])
    print("Harga negatif     :", quality["negative_price"])
    print("Harga nol         :", quality["zero_price"])

    # Menampilkan hasil pemeriksaan quantity
    print("\n[3] PEMERIKSAAN QUANTITY")
    print("Quantity tidak valid :", quality["invalid_quantity"])
    print("Quantity negatif     :", quality["negative_quantity"])
    print("Quantity nol         :", quality["zero_quantity"])
    print("Quantity pecahan     :", quality["fractional_quantity"])

    
    # 10. STATISTIK DESKRIPTIF

    print("\n" + "=" * 60)
    print("STATISTIK DESKRIPTIF DATA PEMBELIAN")
    print("=" * 60)

    inspection.select(
        "unit_price",
        "quantity"
    ).summary(
        "count",
        "mean",
        "stddev",
        "min",
        "25%",
        "50%",
        "75%",
        "max"
    ).show(truncate=False)


    # 11. PEMERIKSAAN PRESISI HARGA

    print("\n" + "=" * 60)
    print("PEMERIKSAAN PRESISI HARGA")
    print("=" * 60)

    price_text = F.trim(
        F.col("Purchase Price Per Unit")
    )

    decimal_digits = F.length(
        F.regexp_replace(
            F.regexp_extract(
                price_text, r"\.([0-9]+)$", 1
            ),
            r"0+$",
            ""
        )
    )

    purchases.agg(
        F.max(decimal_digits).alias(
            "max_decimal_digits"
        ),
        F.count(
            F.when(
                ~price_text.rlike(
                    r"^[+-]?[0-9]+(\.[0-9]+)?$"
                ),
                1
            )
        ).alias("nonstandard_price_format")
    ).show(truncate=False)


    # 12. DISTRIBUSI TAHUN PEMBELIAN

    print("\n" + "=" * 60)
    print("DISTRIBUSI TAHUN PEMBELIAN")
    print("=" * 60)

    inspection.withColumn(
        "year",
        F.year("order_date")
    ).groupBy("year").agg(
        F.count("*").alias("purchase_records")
    ).withColumn(
        "percentage",
        F.round(
            F.col("purchase_records")
            / purchases_count * 100, 2
        )
    ).orderBy("year").show(truncate=False)


    # 13. DISTRIBUSI KATEGORI PRODUK

    print("\n" + "=" * 60)
    print("TOP 10 KATEGORI PRODUK")
    print("=" * 60)

    purchases.filter(
        F.col("Category").isNotNull()
    ).groupBy("Category").agg(
        F.count("*").alias("purchase_records")
    ).withColumn(
        "percentage",
        F.round(
            F.col("purchase_records")
            / purchases_count * 100, 2
        )
    ).orderBy(
        F.desc("purchase_records"),
        F.asc("Category")
    ).show(10, truncate=False)

 
    # 14. DISTRIBUSI DATA DEMOGRAFI

    def show_distribution(df, column, title):

        print("\n" + "=" * 60)
        print(title)
        print("=" * 60)

        df.groupBy(column).agg(
            F.count("*").alias("respondent_records")
        ).withColumn(
            "percentage",
            F.round(
                F.col("respondent_records")
                / survey_count * 100, 2
            )
        ).orderBy(
            F.desc("respondent_records")
        ).show(100, truncate=False)

    show_distribution(
        survey,
        "Q-demos-age",
        "DISTRIBUSI KELOMPOK USIA"
    )

    show_distribution(
        survey,
        "Q-demos-income",
        "DISTRIBUSI PENDAPATAN"
    )

    show_distribution(
        survey,
        "Q-demos-education",
        "DISTRIBUSI TINGKAT PENDIDIKAN"
    )


    # 15. VALIDASI JOIN KEY

    print("\n" + "=" * 60)
    print("VALIDASI SURVEY RESPONSE ID")
    print("=" * 60)

    key = "Survey ResponseID"

    # Mengelompokkan catatan pembelian berdasarkan ID
    purchase_keys = purchases.groupBy(key).agg(
        F.count("*").alias("purchase_records")
    )

    # Mengelompokkan data survei berdasarkan ID
    survey_key_groups = survey.groupBy(key).agg(
        F.count("*").alias("survey_records")
    )

    # Menghitung jumlah ID unik
    purchase_unique_ids = purchase_keys.count()
    survey_unique_ids = survey_key_groups.count()

    # Memeriksa ID yang berulang pada data survei
    duplicate_survey_ids = survey_key_groups.filter(
        F.col("survey_records") > 1
    ).count()

    print("\n[1] KEUNIKAN ID")
    print("ID unik pembelian :", purchase_unique_ids)
    print("ID unik survei    :", survey_unique_ids)
    print("ID survei berulang:", duplicate_survey_ids)

    # Membuat daftar ID survei yang unik
    survey_keys = survey.select(key).distinct()

    # Mencocokkan ID pembelian dengan ID survei
    matched_keys = purchase_keys.join(
        F.broadcast(survey_keys),
        on=key,
        how="inner"
    )

    unmatched_keys = purchase_keys.join(
        F.broadcast(survey_keys),
        on=key,
        how="left_anti"
    )

    matched_result = matched_keys.agg(
        F.count("*").alias("matched_ids"),
        F.coalesce(
            F.sum("purchase_records"),
            F.lit(0)
        ).alias("matched_records")
    ).first()

    unmatched_result = unmatched_keys.agg(
        F.count("*").alias("unmatched_ids"),
        F.coalesce(
            F.sum("purchase_records"),
            F.lit(0)
        ).alias("unmatched_records")
    ).first()

    matched_ids = matched_result["matched_ids"]
    matched_records = matched_result["matched_records"]

    unmatched_ids = unmatched_result["unmatched_ids"]
    unmatched_records = unmatched_result["unmatched_records"]

    match_percentage = (
        matched_records / purchases_count * 100
    )

    # Memeriksa responden tanpa catatan pembelian
    survey_without_purchases = survey_keys.join(
        purchase_keys.select(key),
        on=key,
        how="left_anti"
    ).count()

    print("\n[2] KECOCOKAN ID")
    print("ID pembelian cocok       :", matched_ids)
    print("ID pembelian tidak cocok :", unmatched_ids)
    print("Responden tanpa pembelian:", survey_without_purchases)

    print("\n[3] KECOCOKAN CATATAN PEMBELIAN")
    print("Total catatan       :", purchases_count)
    print("Catatan cocok       :", matched_records)
    print("Catatan tidak cocok :", unmatched_records)
    print("Match percentage    :", f"{match_percentage:.4f}%")

    # Validasi konsistensi perhitungan
    assert (
        matched_records + unmatched_records
        == purchases_count
    )

    print("\n[4] HASIL VALIDASI")

    if duplicate_survey_ids == 0:
        print("Keunikan ID survei: VALID")
    else:
        print("Keunikan ID survei: PERLU PEMERIKSAAN")

    if unmatched_records == 0:
        print("Kecocokan ID pembelian: 100%")
    else:
        print("Terdapat ID yang perlu diperiksa.")

    print("Konsistensi jumlah baris: VALID")

    print("\n" + "=" * 60)
    print("EXPLORATORY DATA ANALYSIS COMPLETED")
    print("=" * 60)


finally:
    spark.stop()
