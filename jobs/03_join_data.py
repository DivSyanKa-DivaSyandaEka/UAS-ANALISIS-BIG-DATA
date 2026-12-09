from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from decimal import Decimal


# 1. INISIALISASI SPARK SESSION

spark = (
    SparkSession.builder
    .appName("Amazon E-Commerce - Data Integration")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    
    # 2. MEMBACA DATA BERSIH DARI HDFS

    clean_path = "hdfs://namenode:8020/user/hadoop/clean"

    purchases = spark.read.parquet(
        f"{clean_path}/purchases"
    )

    survey = spark.read.parquet(
        f"{clean_path}/survey"
    )

    key = "survey_response_id"


    # 3. VALIDASI DATA SEBELUM JOIN

    print("\n" + "=" * 60)
    print("VALIDASI DATA SEBELUM JOIN")
    print("=" * 60)

    def summarize_data(df):

        return df.agg(

            F.count("*").alias("total_rows"),

            F.countDistinct(key).alias(
                "unique_respondents"
            ),

            F.sum("purchase_value").alias(
                "total_purchase_value"
            ),

            F.sum("quantity").alias(
                "total_quantity"
            )

        ).first().asDict()

    purchases_before = summarize_data(purchases)

    survey_count = survey.count()

    survey_unique = survey.select(
        key
    ).distinct().count()

    survey_missing_id = survey.filter(
        F.col(key).isNull()
        | F.col(key).rlike(r"(?U)^\s*$")
    ).count()

    print("\nData pembelian:")

    for column, value in purchases_before.items():
        print(f"{column:25s}: {value}")

    print("Jumlah kolom:", len(purchases.columns))

    print("\nData survei:")
    print("Jumlah baris :", survey_count)
    print("Jumlah kolom :", len(survey.columns))
    print("ID unik      :", survey_unique)
    print("Missing ID   :", survey_missing_id)

    # Validasi berdasarkan hasil preprocessing
    assert purchases_before["total_rows"] == 1810793
    assert purchases_before["unique_respondents"] == 5026

    assert (
        purchases_before["total_purchase_value"]
        == Decimal("43125629.76")
    )

    assert purchases_before["total_quantity"] == 1971309

    assert len(purchases.columns) == 11
    assert len(survey.columns) == 9

    assert survey_count == 5027
    assert survey_unique == survey_count
    assert survey_missing_id == 0

    print("\nValidasi data sebelum join: BERHASIL")


    # 4. PROSES DATA INTEGRATION

    print("\n" + "=" * 60)
    print("PROSES DATA INTEGRATION")
    print("=" * 60)

    print("Metode join    : Left Join")
    print("Strategi join  : Broadcast Join")
    print("Join key       :", key)
    print("Tabel utama    : Data pembelian")
    print("Tabel tambahan : Data survei")

    # Penanda untuk memeriksa kecocokan data survei
    survey_marked = survey.withColumn(
        "_survey_matched",
        F.lit(1)
    )

    joined_with_marker = purchases.join(
        F.broadcast(survey_marked),
        on=key,
        how="left"
    )

    # Memeriksa catatan yang tidak memiliki pasangan
    unmatched_records = joined_with_marker.filter(
        F.col("_survey_matched").isNull()
    ).count()

    # Menghapus atribut penanda sementara
    integrated = joined_with_marker.drop(
        "_survey_matched"
    )

    print("\nCatatan tanpa pasangan survei:",
          unmatched_records)

    assert unmatched_records == 0

    print("Kecocokan data pembelian: 100%")


    # 5. VALIDASI HASIL JOIN

    print("\n" + "=" * 60)
    print("VALIDASI HASIL JOIN")
    print("=" * 60)

    purchases_after = summarize_data(integrated)

    for column, value in purchases_after.items():
        print(f"{column:25s}: {value}")

    print("Jumlah kolom:", len(integrated.columns))

    # Memastikan jumlah baris dan nilai tidak berubah
    assert purchases_after == purchases_before

    assert len(integrated.columns) == 19

    print("\nValidasi jumlah baris       : BERHASIL")
    print("Validasi jumlah responden   : BERHASIL")
    print("Validasi total pembelian    : BERHASIL")
    print("Validasi total quantity     : BERHASIL")
    print("Validasi jumlah kolom       : BERHASIL")


    # 6. VALIDASI ATRIBUT DEMOGRAFI

    print("\n" + "=" * 60)
    print("VALIDASI ATRIBUT DEMOGRAFI")
    print("=" * 60)

    demographic_columns = [
        column
        for column in survey.columns
        if column != key
    ]

    def check_demographic_missing(df):

        return df.agg(
            *[
                F.count(
                    F.when(
                        F.col(column).isNull()
                        | F.col(column).rlike(r"(?U)^\s*$")
                        | (
                            F.upper(F.trim(F.col(column)))
                            == "NULL"
                        ),
                        1
                    )
                ).alias(column)

                for column in demographic_columns
            ]
        ).first().asDict()

    demographic_missing = check_demographic_missing(
        integrated
    )

    for column, count in demographic_missing.items():
        print(f"{column:30s}: {count}")

    assert all(
        count == 0
        for count in demographic_missing.values()
    )

    print("\nValidasi atribut demografi: BERHASIL")


    # 7. SKEMA DATA GABUNGAN

    print("\n" + "=" * 60)
    print("SKEMA DATA GABUNGAN")
    print("=" * 60)

    integrated.printSchema()


    # 8. CONTOH DATA GABUNGAN

    print("\n" + "=" * 60)
    print("CONTOH DATA GABUNGAN")
    print("=" * 60)

    integrated.select(
        "year",
        "month",
        "category",
        "quantity",
        "purchase_value",
        "age_group"
    ).show(10, truncate=False)

    print("\n" + "=" * 60)
    print("DATA INTEGRATION COMPLETED")
    print("=" * 60)


    # 9. MENYIMPAN DATA GABUNGAN KE HDFS

    print("\n" + "=" * 60)
    print("PENYIMPANAN DATA GABUNGAN KE HDFS")
    print("=" * 60)

    output_path = f"{clean_path}/data_gabungan"

    integrated.write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(output_path)

    print("Format     : Parquet")
    print("Compression: Snappy")
    print("Output     :", output_path)


    # 10. VALIDASI DATASET AKHIR

    print("\n" + "=" * 60)
    print("VALIDASI DATASET AKHIR")
    print("=" * 60)

    final_data = spark.read.parquet(output_path)

    final_summary = summarize_data(final_data)

    for column, value in final_summary.items():
        print(f"{column:25s}: {value}")

    print("Jumlah kolom:", len(final_data.columns))

    # Validasi periode penelitian
    date_range = final_data.agg(

        F.min("order_date").alias("min_date"),
        F.max("order_date").alias("max_date")

    ).first()

    print("Tanggal minimum:", date_range["min_date"])
    print("Tanggal maksimum:", date_range["max_date"])

    # Memastikan data yang tersimpan tetap konsisten
    assert final_summary == purchases_before

    assert len(final_data.columns) == 19

    assert final_data.dtypes == integrated.dtypes

    assert str(date_range["min_date"]) == "2018-01-01"
    assert str(date_range["max_date"]) == "2022-12-31"

    assert all(
        count == 0
        for count in check_demographic_missing(
            final_data
        ).values()
    )

    print("\nValidasi jumlah baris      : BERHASIL")
    print("Validasi jumlah kolom      : BERHASIL")
    print("Validasi tipe data         : BERHASIL")
    print("Validasi responden         : BERHASIL")
    print("Validasi total pembelian   : BERHASIL")
    print("Validasi total quantity    : BERHASIL")
    print("Validasi periode           : BERHASIL")
    print("Validasi atribut demografi : BERHASIL")

    print("\n" + "=" * 60)
    print("DATA INTEGRATION AND STORAGE COMPLETED")
    print("=" * 60)

finally:
    spark.stop()
