from decimal import Decimal
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Verify Integrated Dataset").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    df = spark.read.parquet(
        "hdfs://namenode:8020/user/hadoop/clean/data_gabungan"
    )

    df.printSchema()

    stats = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("survey_response_id").alias("respondents"),
        F.sum("quantity").alias("units"),
        F.sum("purchase_value").alias("value"),
        F.min("order_date").alias("min_date"),
        F.max("order_date").alias("max_date")
    ).first()

    print(stats.asDict())
    print("Columns:", len(df.columns))

    assert stats.rows == 1810793
    assert stats.respondents == 5026
    assert stats.units == 1971309
    assert stats.value == Decimal("43125629.76")
    assert len(df.columns) == 19
    assert str(stats.min_date) == "2018-01-01"
    assert str(stats.max_date) == "2022-12-31"

    print("INTEGRATED DATASET VERIFIED")

finally:
    spark.stop()
