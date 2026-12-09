# Panduan Serah Terima Dataset — Anggota 3

## 1. Berkas dan prasyarat

Terima `data_gabungan.zip` (122.726.628 byte) dari anggota 2 melalui penyimpanan bersama kelompok. Gunakan versi repository yang sudah memuat konfigurasi Spark anggota 2 (service `spark-master` dan `spark-worker`), bukan compose awal yang hanya berisi Hadoop. Siapkan Docker Desktop, WSL2, image `apache/hadoop:3.4.2` dan `spark:3.5.9-python3` serta konfigurasi yang sama. Seluruh perintah PowerShell dijalankan dari root repository pada laptop anggota 3.

ZIP berisi folder `data_gabungan` dengan tiga file `.snappy.parquet` dan `_SUCCESS`. Total ukuran empat file setelah ekstraksi adalah 143.289.561 byte. Jangan memasukkan dataset ini ke GitHub; simpan secara terbatas untuk kelompok.

## 2. Ekstrak dan periksa data lokal

```powershell
New-Item -ItemType Directory -Force -Path ".\data\processed"
```

Salin ZIP ke `data/processed/data_gabungan.zip`. Jika folder `data/processed/data_gabungan` sudah ada, periksa dahulu isinya; jangan menimpa salinan yang sudah tervalidasi tanpa alasan. Untuk folder tujuan baru:

```powershell
Expand-Archive -Path ".\data\processed\data_gabungan.zip" -DestinationPath ".\data\processed"
Get-ChildItem ".\data\processed\data_gabungan" -File | Measure-Object -Property Length -Sum
```

Target: `Count : 4`, `Sum : 143289561`. Jika arsip diekstrak dengan struktur berbeda, pastikan ketiga file Parquet dan `_SUCCESS` langsung berada dalam folder `data/processed/data_gabungan`.

## 3. Jalankan Hadoop dan Spark

```powershell
docker compose config --services
docker compose up -d namenode datanode spark-master spark-worker
docker compose ps
docker compose exec namenode hdfs dfsadmin -safemode get
```

Pastikan empat service berjalan, NameNode sudah keluar dari safe mode dan DataNode tersedia. ResourceManager dan NodeManager tidak diperlukan untuk job Spark standalone ini; jika sedang menjalankan MapReduce, jangan menghentikan service YARN tanpa koordinasi.

## 4. Masukkan Parquet ke HDFS

Compose proyek menggunakan bind mount `./data:/data` pada NameNode, sehingga folder lokal dapat diakses sebagai `/data/processed/data_gabungan`.

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/clean
docker compose exec namenode hdfs dfs -ls /user/hadoop/clean
```

Jika `data_gabungan` belum ada di HDFS, jalankan:

```powershell
docker compose exec namenode hdfs dfs -put /data/processed/data_gabungan /user/hadoop/clean/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/clean/data_gabungan
docker compose exec namenode hdfs fsck /user/hadoop/clean/data_gabungan -files -blocks
```

Target: tiga file Parquet, `_SUCCESS`, status HEALTHY, missing blocks = 0, corrupt blocks = 0. Jika direktori sudah ada, gunakan validasi berikut dahulu. Jangan menjalankan `-put` berulang ke tujuan yang sama atau menghapus hasil tanpa persetujuan.

## 5. Verifikasi dataset dengan PySpark

Buat file `jobs/verify_integrated_input.py` dengan isi berikut:

```python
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
```

Jalankan:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --driver-memory 512m `
  --executor-memory 768m `
  --executor-cores 2 `
  --total-executor-cores 2 `
  --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --conf spark.hadoop.dfs.replication=1 `
  --conf spark.sql.shuffle.partitions=8 `
  /opt/jobs/verify_integrated_input.py
```

Jika semua pemeriksaan berhasil, dataset siap dipakai. Konfigurasi mengikuti laptop anggota 2 dan dapat disesuaikan dengan sumber daya laptop anggota 3. Script verifikasi ini belum dijalankan di laptop anggota 3.

## 6. Pertanyaan bisnis dan arahan analisis

| No. | Pertanyaan bisnis | Metrik dan arah analisis |
|---|---|---|
| 1 | Bagaimana perbedaan preferensi kategori produk berdasarkan kelompok usia konsumen Amazon? | Proporsi catatan kategori diketahui di dalam masing-masing kelompok usia; laporkan cakupan kategori. |
| 2 | Bagaimana perbedaan rata-rata pengeluaran dan frekuensi pembelian konsumen Amazon berdasarkan tingkat pendapatan rumah tangga? | Total nilai dan jumlah catatan per ID, kemudian rata-rata/median dalam setiap kelompok pendapatan. |
| 3 | Bagaimana perbedaan pola pembelian dan preferensi kategori produk konsumen Amazon berdasarkan gender? | Pengeluaran dan jumlah catatan per responden; proporsi kategori diketahui per kelompok gender. |
| 4 | Bagaimana perubahan tren jumlah dan nilai pembelian konsumen Amazon selama periode 2018–2022 berdasarkan kelompok usia dan tingkat pendapatan rumah tangga? | Jumlah catatan, total nilai, dan jumlah responden aktif per tahun; tampilkan juga ukuran kelompok/per responden bila membandingkan perilaku. |
| 5 | Segmen konsumen berdasarkan kombinasi kelompok usia dan tingkat pendapatan rumah tangga manakah yang memiliki rata-rata nilai pembelian dan frekuensi pembelian tertinggi per responden? | Agregasi per ID, lalu per kombinasi usia–pendapatan; buat peringkat nilai dan frekuensi secara terpisah. |
| 6 | Bagaimana perbedaan preferensi kategori produk dan rata-rata pengeluaran per responden berdasarkan wilayah tempat tinggal dan tingkat pendapatan rumah tangga? | Gunakan residence_state, bukan shipping_state; hitung proporsi kategori serta pengeluaran per responden; perhatikan ukuran segmen. |

Gunakan PySpark DataFrame dan setidaknya satu analisis dengan Spark SQL. Simpan hasil agregasi analisis dalam Parquet di HDFS pada direktori output yang terpisah dari dataset input, dan gunakan hasil agregasi untuk visualisasi. Jangan mengumpulkan seluruh dataset ke driver menggunakan `collect()` atau `toPandas()`; gunakan hanya hasil agregasi kecil.

Baca `docs/data_dictionary.md` untuk definisi dan keterbatasan data. Frekuensi adalah jumlah catatan, bukan jumlah pesanan unik. `Unknown` tidak ikut peringkat kategori diketahui, tetapi tetap masuk perhitungan total pembelian. Jawaban `Prefer not to say` dilaporkan terpisah. Demografi menggambarkan saat survei, bukan tiap tahun; akun bisa digunakan bersama. Batas awal 10 responden per segmen untuk penyajian merupakan usulan, bukan jaminan kecukupan statistik.

## 7. Reproduksi dan keamanan

Untuk kebutuhan demo/reproduksi penuh, repository tetap menyertakan konfigurasi Hadoop/Spark, kode ingest dan MapReduce anggota 1, `01_exploration.py`, `01b_eda_visualization.py`, `02_preprocessing.py` dan `03_join_data.py`. Paket Parquet hanya mempercepat serah terima pekerjaan anggota 3, bukan pengganti pembuktian pipeline lengkap.

Jangan menjalankan `docker compose down -v` karena volume HDFS dapat terhapus. Jangan unggah data mentah, ZIP hasil, atau catatan individual ke repository publik. Koordinasikan perubahan compose dan README dengan anggota lain.
