from pyspark.sql import SparkSession

# 1. Membuat Spark Session
spark = (
    SparkSession.builder
    .appName("Test Spark HDFS Connection")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("=" * 60)
    print("PENGUJIAN KONEKSI SPARK DAN HDFS")
    print("=" * 60)

    # 2. Informasi Spark
    print("Spark Version :", spark.version)
    print("Spark Master  :", spark.sparkContext.master)

    # 3. Lokasi dataset di HDFS
    purchases_path = (
        "hdfs://namenode:8020/user/hadoop/raw/amazon-purchases.csv"
    )

    survey_path = (
        "hdfs://namenode:8020/user/hadoop/raw/survey.csv"
    )

    # 4. Membaca dataset pembelian
    purchases = spark.read.csv(
        purchases_path,
        header=True
    )

    print("\n[1] TEST READ AMAZON PURCHASES")
    print("Jumlah kolom :", len(purchases.columns))
    print("Sampel baris :", purchases.limit(5).count())

    # 5. Membaca dataset demografi
    survey = spark.read.csv(
        survey_path,
        header=True
    )

    print("\n[2] TEST READ SURVEY")
    print("Jumlah kolom :", len(survey.columns))
    print("Sampel baris :", survey.limit(5).count())

    # 6. Membuat data sederhana untuk pengujian
    test_df = spark.range(5)

    # 7. Menyimpan data uji ke HDFS
    output_path = (
        "hdfs://namenode:8020/user/hadoop/test/spark_hdfs_connection"
    )

    test_df.write.mode("overwrite").parquet(output_path)

    print("\n[3] TEST WRITE PARQUET")
    print("Output path :", output_path)

    # 8. Membaca kembali hasil penyimpanan
    result = spark.read.parquet(output_path)

    print("\n[4] TEST READ PARQUET")
    result.show()

    total_rows = result.count()
    print("Jumlah baris hasil :", total_rows)

    # 9. Validasi hasil
    assert total_rows == 5, "Jumlah baris tidak sesuai"

    print("\n" + "=" * 60)
    print("SPARK HDFS CONNECTION TEST SUCCESS")
    print("=" * 60)

finally:
    # 10. Menghentikan Spark Session
    spark.stop()
