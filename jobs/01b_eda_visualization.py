from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from html import escape
from pathlib import Path

# 1. INISIALISASI SPARK

spark = (
    SparkSession.builder
    .appName("Amazon E-Commerce - EDA Visualization")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    
    # 2. MEMBACA DATASET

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

    # 3. AGREGASI DATA

    year_data = purchases.withColumn(
        "year",
        F.year(
            F.to_date("Order Date", "yyyy-MM-dd")
        )
    ).groupBy("year").count().orderBy("year").collect()

    category_data = purchases.filter(
        F.col("Category").isNotNull()
    ).groupBy("Category").count().orderBy(
        F.desc("count"),
        F.asc("Category")
    ).limit(10).collect()

    age_data = survey.groupBy(
        "Q-demos-age"
    ).count().orderBy(
        "Q-demos-age"
    ).collect()

    income_data = survey.groupBy(
        "Q-demos-income"
    ).count().orderBy(
        F.desc("count")
    ).collect()

    education_data = survey.groupBy(
        "Q-demos-education"
    ).count().orderBy(
        F.desc("count")
    ).collect()


    # 4. FUNGSI PEMBUATAN GRAFIK

    def create_chart(title, data, unit, color):

        max_value = max(row["count"] for row in data)

        chart = f"""
        <section class="chart">
            <h2>{escape(title)}</h2>
            <p>Satuan: {escape(unit)}</p>
        """

        for row in data:

            label = str(row[0])
            value = row["count"]

            width = value / max_value * 100

            formatted_value = f"{value:,}".replace(",", ".")

            chart += f"""
            <div class="label">
                <span>{escape(label)}</span>
                <strong>{formatted_value}</strong>
            </div>

            <div class="track">
                <div class="bar" style="
                    width:{width}%;
                    background:{color};
                "></div>
            </div>
            """

        chart += "</section>"

        return chart


    # 5. MEMBUAT LAPORAN VISUALISASI

    html = """
    <!DOCTYPE html>
    <html lang="id">
    <head>
        <meta charset="UTF-8">
        <title>Amazon E-Commerce - EDA</title>

        <style>
            body {
                font-family: Arial, sans-serif;
                background: #f1f5f9;
                color: #1e293b;
                max-width: 1000px;
                margin: 30px auto;
                padding: 20px;
            }

            h1 {
                color: #17365d;
            }

            h2 {
                font-size: 21px;
                color: #17365d;
                margin-top: 0;
            }

            .chart {
                background: white;
                border: 1px solid #dce3eb;
                border-radius: 10px;
                padding: 25px;
                margin-bottom: 25px;
            }

            .label {
                display: flex;
                justify-content: space-between;
                gap: 20px;
                margin-top: 14px;
                margin-bottom: 6px;
                font-size: 14px;
            }

            .track {
                background: #e2e8f0;
                border-radius: 4px;
                overflow: hidden;
            }

            .bar {
                height: 22px;
                border-radius: 4px;
            }

            p {
                color: #64748b;
            }
        </style>
    </head>

    <body>
        <h1>Exploratory Data Analysis</h1>
        <h3>Amazon E-Commerce dan Data Demografi</h3>
        <p>Hadoop HDFS dan Apache Spark 3.5.9</p>
    """

    html += create_chart(
        "1. Distribusi Tahun Pembelian",
        year_data,
        "Catatan pembelian",
        "#397BC0"
    )

    html += """
        <p>Catatan: cakupan data tahun 2023 dan 2024
        perlu diperhatikan dalam perbandingan tren tahunan.</p>
    """

    html += create_chart(
        "2. Top 10 Kategori Produk",
        category_data,
        "Catatan pembelian",
        "#397BC0"
    )

    html += create_chart(
        "3. Distribusi Kelompok Usia",
        age_data,
        "Responden",
        "#269A82"
    )

    html += create_chart(
        "4. Distribusi Pendapatan",
        income_data,
        "Responden",
        "#269A82"
    )

    html += create_chart(
        "5. Distribusi Tingkat Pendidikan",
        education_data,
        "Responden",
        "#8270BB"
    )

    html += """
        <p>Sumber: hasil agregasi PySpark dari dataset
        Amazon Purchases dan Survey pada HDFS.</p>
    </body>
    </html>
    """


    # 6. MENYIMPAN HASIL VISUALISASI
    
    output_path = Path("/tmp/eda_visualization.html")

    output_path.write_text(
        html,
        encoding="utf-8"
    )

    print("\n" + "=" * 60)
    print("EDA VISUALIZATION COMPLETED")
    print("=" * 60)

    print("Total grafik : 5")
    print("Output       :", output_path)

finally:
    spark.stop()
