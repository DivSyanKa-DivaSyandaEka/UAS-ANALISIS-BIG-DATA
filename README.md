# Analisis Pola Pembelian Konsumen Amazon Berdasarkan Karakteristik Demografis Menggunakan Hadoop dan Apache Spark

Proyek Ujian Akhir Semester (UAS) Analisis Big Data  
S1 Sains Data - Kelompok 7 / 2023D  
Universitas Negeri Surabaya

## Anggota Kelompok

| Nama | NIM | GitHub |
|---|---|---|
| Diva Cahya Fatikhah | 23031554206 | [@divacahya21](https://github.com/divacahya21) |
| Rosdiana Vivia Syandana | 23031554171 | [@vviasyanda](https://github.com/vviasyanda) |
| Eka Arinda Wulandari | 23031554185 | [@ekaarinda](https://github.com/ekaarinda) |

## Deskripsi Proyek

Proyek ini bertujuan menganalisis pola pembelian konsumen Amazon berdasarkan karakteristik demografis dengan memanfaatkan teknologi Big Data.

Data riwayat pembelian konsumen diintegrasikan dengan data survei demografis melalui atribut `Survey ResponseID`. Infrastruktur pemrosesan data dibangun menggunakan Docker Compose, Hadoop Distributed File System (HDFS), YARN, MapReduce, dan Apache Spark dengan pendekatan batch processing.

Hasil analisis memberikan gambaran mengenai tren pembelian, preferensi kategori produk, serta perbedaan pengeluaran konsumen berdasarkan karakteristik demografis sebagai bahan pertimbangan dalam pengembangan strategi bisnis. Analisis batch menghasilkan 14 tabel Parquet, 14 CSV agregat, dan 16 grafik visualisasi. Sebagai pengembangan tambahan, proyek juga mengimplementasikan simulasi streaming menggunakan Apache Kafka, Spark Structured Streaming, dan Apache Cassandra.

## Tujuan Proyek

- Membangun infrastruktur Big Data menggunakan Docker Compose, Hadoop, dan Apache Spark.
- Mengimplementasikan penyimpanan dan pemrosesan data terdistribusi menggunakan HDFS, YARN, dan MapReduce.
- Melakukan eksplorasi, pembersihan, dan integrasi data pembelian dengan data demografis konsumen.
- Menganalisis pola pembelian konsumen menggunakan Spark DataFrame API dan Spark SQL.
- Menghasilkan visualisasi, wawasan bisnis, dan rekomendasi berdasarkan hasil analisis.

## Dataset

Dataset yang digunakan adalah **Open e-commerce 1.0: Five years of crowdsourced U.S. Amazon purchase histories with user demographics**, yang diperoleh dari repositori Harvard Dataverse.

- Sumber: [Harvard Dataverse](https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/YGLYDY)
- DOI: [10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY)
- Lisensi dataset: [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/)
- Periode tanggal pembelian pada CSV mentah (hasil EDA): 1 Januari 2018 – 15 Agustus 2024
- Periode analisis bisnis: 1 Januari 2018 – 31 Desember 2022
- Cakupan wilayah: Amerika Serikat
- Format data: CSV
- Total ukuran dataset: 314,42 MB

Dataset terdiri dari riwayat pembelian Amazon dan hasil survei yang mencakup karakteristik demografis serta perilaku konsumen.

### Spesifikasi Dataset

| Nama File | Jumlah Record | Jumlah Atribut | Ukuran |
|---|---:|---:|---:|
| `amazon-purchases.csv` | 1.850.717 | 8 | 313,07 MB |
| `survey.csv` | 5.027 | 23 | 1,34 MB |
| `fields.csv` | 23 | 2 | 2,53 KB |

File utama yang digunakan:

- `amazon-purchases.csv` - Data riwayat pembelian konsumen Amazon.
- `survey.csv` - Data survei dan karakteristik demografis konsumen.
- `fields.csv` - Dokumentasi dan deskripsi atribut pada data survei.

### Validasi Dataset Mentah

| Indikator | Hasil |
|---|---:|
| Total catatan pembelian | 1.850.717 |
| Total responden survei | 5.027 |
| Invalid purchase rows | 0 |
| Invalid survey rows | 0 |
| Unique survey IDs | 5.027 |
| Duplicate survey IDs | 0 |
| Matched purchase records | 1.850.717 |
| Unmatched purchase records | 0 |
| Join key match rate | 100% |

Kedua dataset utama dihubungkan menggunakan atribut `Survey ResponseID` dengan relasi many-to-one, yaitu satu responden dapat memiliki banyak catatan pembelian.

Informasi lebih lengkap mengenai atribut, missing value, validasi dataset, dan keterbatasan data dapat dilihat pada [Dataset Documentation](docs/dataset_documentation.md).

## Pertanyaan Bisnis

1. Bagaimana perbedaan preferensi kategori produk berdasarkan kelompok usia konsumen Amazon?
2. Bagaimana perbedaan rata-rata pengeluaran dan frekuensi pembelian konsumen Amazon berdasarkan tingkat pendapatan rumah tangga?
3. Bagaimana perbedaan pola pembelian dan preferensi kategori produk konsumen Amazon berdasarkan gender?
4. Bagaimana perubahan tren jumlah dan nilai pembelian konsumen Amazon selama periode 2018–2022 berdasarkan kelompok usia dan tingkat pendapatan rumah tangga?
5. Segmen konsumen berdasarkan kombinasi kelompok usia dan tingkat pendapatan rumah tangga manakah yang memiliki rata-rata nilai pembelian dan frekuensi pembelian tertinggi per responden?
6. Bagaimana perbedaan preferensi kategori produk dan rata-rata pengeluaran per responden berdasarkan wilayah tempat tinggal dan tingkat pendapatan rumah tangga?

## Arsitektur Sistem

Proyek ini menggunakan arsitektur batch processing dengan komponen utama yang dijalankan dalam lingkungan Docker Compose. Visualisasi hasil agregasi dilakukan pada Python lokal melalui Jupyter Notebook. Jalur streaming dan Cassandra dijelaskan secara terpisah pada bagian implementasi tambahan.

| Komponen | Fungsi |
|---|---|
| Docker Compose | Mengelola dan menjalankan layanan dalam container. |
| Hadoop HDFS | Menyimpan data mentah, data bersih, dan hasil pengolahan secara terdistribusi. |
| Hadoop YARN | Mengelola sumber daya dan eksekusi job MapReduce. |
| MapReduce | Melakukan pemrosesan dan agregasi awal pada dataset. |
| Apache Spark | Melakukan eksplorasi, pembersihan, integrasi, dan analisis data. |
| Apache Parquet | Menyimpan hasil pemrosesan data dalam format kolumnar. |
| Python | Mengembangkan skrip pemrosesan dan visualisasi data. |
| PowerShell | Mengotomatisasi konfigurasi dan eksekusi pipeline Hadoop. |

### Alur Pemrosesan Data

```mermaid
flowchart TD
    A["Amazon Purchases CSV"] --> V["Dataset Validation"]
    B["Survey CSV"] --> V
    V --> C["Hadoop HDFS - Raw Data"]
    C --- PV["Persistent Volumes"]

    C --> D["Hadoop MapReduce"]
    D --> F["HDFS MapReduce Output"]
    F --> T["Category Count and Top 10 Results"]

    C --> E["Apache Spark"]
    E --> G["Exploratory Data Analysis"]
    G --> H["Filtering 2018–2022 and Data Cleaning"]
    H --> FE["Feature Engineering and Survey Selection"]
    FE --> CP["HDFS - Purchases and Survey Parquet"]
    CP --> I["Left Join + Broadcast and Validation"]
    I --> J["HDFS - Integrated Parquet"]
    J --> K["Spark DataFrame API"]
    J --> L["Spark SQL"]
    K --> M["HDFS - Output Parquet"]
    L --> M
    M --> X["HDFS - Aggregated CSV"]
    X --> Y["Local CSV"]
    Y --> N["Jupyter Notebook - Visualization"]
    N --> O["Business Insights"]
    T --> R["Final Report"]
    O --> R

    classDef source fill:#F4E8D5,stroke:#B89B72,color:#333
    classDef storage fill:#DCE8F5,stroke:#7895B2,color:#333
    classDef processing fill:#DFEEE4,stroke:#659A83,color:#333
    classDef spark fill:#FCE8D5,stroke:#C99A65,color:#333
    classDef output fill:#EEE5F5,stroke:#A994BA,color:#333

    class A,B source
    class C,PV,F,CP,J,M,X,Y storage
    class V,D processing
    class E,G,H,FE,I,K,L spark
    class T,N,O,R output
```

Diagram infrastruktur awal dapat dilihat pada [System Architecture](docs/system_architecture.md). Konfigurasi Spark dan alur pengolahan lanjutan dijelaskan dalam [Spark Processing](docs/spark_processing.md). Tahap analisis bisnis, penyimpanan Parquet, ekspor CSV, dan visualisasi pada diagram telah selesai dikerjakan oleh anggota 3. Diagram ini menggambarkan jalur batch; jalur streaming dan Cassandra tersedia pada [Streaming and Cassandra Documentation](docs/streaming_and_cassandra.md).

## Metode

Tahapan pengerjaan proyek meliputi:

1. **Data Preparation**  
   Identifikasi sumber data, validasi volume dataset, pemeriksaan struktur atribut, missing value, validasi join key, dan penyusunan kamus data.

2. **Infrastructure Setup**  
   Konfigurasi klaster Hadoop menggunakan Docker Compose, termasuk NameNode, DataNode, ResourceManager, NodeManager, dan persistent volume. Apache Spark 3.5.9 dijalankan dalam mode standalone dengan satu Spark Master dan satu Spark Worker, terhubung ke HDFS.

3. **Data Ingestion**  
   Memasukkan data pembelian dan data survei ke Hadoop Distributed File System (HDFS).

4. **MapReduce Processing**  
   Melakukan agregasi awal berupa penghitungan jumlah catatan pembelian berdasarkan kategori produk menggunakan Hadoop Streaming dan Python.

5. **Exploratory Data Analysis**  
   Mengidentifikasi karakteristik data, distribusi atribut, missing value, dan kondisi awal dataset.

6. **Data Preprocessing**  
   Membatasi periode 2018–2022, menangani nilai kosong sesuai fungsi atribut, mengonversi tipe data, memilih atribut survei, serta membuat fitur `year`, `month`, dan `purchase_value`. Baris identik dan nilai ekstrem dipertahankan karena belum terbukti sebagai kesalahan. Kedua dataset bersih disimpan sebagai Parquet.

7. **Data Integration**  
   Menggabungkan data pembelian dan data survei menggunakan `survey_response_id` melalui Left Join dengan strategi Broadcast Join, kemudian memvalidasi dan menyimpan dataset gabungan sebagai Parquet di HDFS.

8. **Data Analysis**  
   Memvalidasi kembali dataset gabungan dan menjawab enam pertanyaan bisnis menggunakan Spark DataFrame API dan Spark SQL. Hasil agregasi disimpan sebagai 14 tabel Parquet di HDFS.

9. **Data Visualization and Business Insights**  
   Mengekspor hasil agregasi menjadi 14 CSV, menyalinnya ke perangkat lokal, dan menghasilkan 16 grafik melalui Jupyter Notebook. Hasil analisis digunakan untuk menyusun interpretasi, rekomendasi bisnis, dan KPI evaluasi.

## Struktur Repository

```text
.
├── data/
│   └── .gitkeep
├── docs/
│   ├── screenshots/
│   ├── dataset_documentation.md
│   ├── system_architecture.md
│   ├── data_dictionary.md
│   ├── data_quality_report.md
│   ├── eda_visualization.html
│   ├── panduan_anggota_3.md
│   ├── spark_processing.md
│   ├── streaming_and_cassandra.md
│   ├── business_insights.md
│   └── environment_anggota_3.md
├── jobs/
│   ├── 00_test_spark_hdfs.py
│   ├── 01_exploration.py
│   ├── 01b_eda_visualization.py
│   ├── 02_preprocessing.py
│   ├── 03_join_data.py
│   ├── 04_prepare_streaming_events.py
│   ├── 04b_create_event_manifest.py
│   ├── 05_kafka_producer.py
│   ├── 06_validate_kafka_events.py
│   ├── 07_structured_streaming.py
│   ├── 08_create_cassandra_schema.cql
│   ├── 09_save_to_cassandra.py
│   ├── 10_validate_cassandra.cql
│   ├── verify_integrated_input.py
│   ├── validate_integrated_quality.py
│   ├── 11_analysis_q1_age_category.py
│   ├── 12_analysis_q2_income.py
│   ├── 13_analysis_q3_gender.py
│   ├── 14_analysis_q4_purchase_trends.py
│   ├── 15_analysis_q5_age_income.py
│   ├── 16_analysis_q6_region_income.py
│   ├── 17_validate_analysis_outputs.py
│   └── 18_export_visualization_csv.py
├── mapreduce/
│   ├── mapper.py
│   ├── reducer.py
│   ├── summarize_results.py
│   └── results/
│       ├── category_count.tsv
│       └── top_10_categories.csv
├── notebooks/
│   └── visualization.ipynb
├── output/
│   ├── csv/                     # 14 CSV agregat
│   └── figures/                 # 16 grafik PNG
├── scripts/
│   ├── setup_hadoop.ps1
│   ├── ingest_data.ps1
│   ├── run_mapreduce.ps1
│   ├── export_results.ps1
│   ├── validate_dataset.py
│   └── validate_join_key.py
├── .gitignore
├── config
├── docker-compose.yml
├── requirements-visualization.txt
└── README.md
```

### Deskripsi Folder

| Folder | Keterangan |
|---|---|
| `data/` | Penyimpanan dataset mentah, hasil pengolahan, event streaming, manifest, checkpoint, dan cache konektor secara lokal (tidak dilacak Git, kecuali `.gitkeep`). |
| `docs/` | Dokumentasi dataset, arsitektur, Spark, kualitas data, visualisasi EDA, Kafka, Cassandra, serah terima, environment, business insights, dan screenshot implementasi. |
| `jobs/` | Program pengujian koneksi, EDA, preprocessing, integrasi, Kafka Producer, Structured Streaming, Cassandra, validasi dataset gabungan, analisis Q1–Q6, validasi hasil, dan ekspor CSV. |
| `mapreduce/` | Program mapper, reducer, dan ringkasan hasil. |
| `mapreduce/results/` | Hasil agregasi MapReduce. |
| `notebooks/` | Notebook visualisasi hasil agregasi enam pertanyaan bisnis. |
| `output/csv/` | CSV agregat untuk visualisasi (bukan catatan pembelian individu). |
| `output/figures/` | Grafik PNG hasil notebook. |
| `scripts/` | Script validasi dataset dan otomatisasi Hadoop. |

Dataset mentah dan Parquet hasil integrasi tidak disertakan dalam repository. Dataset mentah dapat diperoleh dari sumber resmi Harvard Dataverse. Dataset gabungan dapat direproduksi melalui pipeline atau diterima melalui penyimpanan bersama kelompok dengan akses terbatas.

## Installation and Setup

### 1. System Requirements

- Windows dengan PowerShell.
- Docker Desktop dengan Docker Compose.
- Git.
- Python 3 untuk validasi dataset dan pengolahan hasil lokal.
- Visual Studio Code atau code editor lainnya.
- Untuk visualisasi: Python 3.10.11 (versi yang diuji), ekstensi Python dan Jupyter pada VS Code, serta library dalam `requirements-visualization.txt`.
- RAM minimal 8 GB.
- Ruang penyimpanan kosong minimal 20 GB.

### 2. Clone Repository

Clone repository menggunakan URL yang tersedia pada menu Code di halaman GitHub repository, kemudian buka folder project melalui terminal atau Visual Studio Code.

### 3. Prepare Dataset

Download dataset melalui [Harvard Dataverse](https://doi.org/10.7910/DVN/YGLYDY).

Simpan ketiga file CSV ke folder `data/`:

```text
data/
├── amazon-purchases.csv
├── survey.csv
└── fields.csv
```

### 4. Verify Environment

```powershell
docker --version
docker compose version
git --version
py --version
```

Pastikan Docker Desktop sudah berjalan sebelum melanjutkan.

### 5. Validate Dataset

```powershell
py .\scripts\validate_dataset.py
py .\scripts\validate_join_key.py
```

Validasi mencakup ukuran file, jumlah record, jumlah atribut, missing value, konsistensi struktur, serta kecocokan ID antardataset.

## How to Run

Script otomatisasi berikut disiapkan untuk mempermudah reproduksi pipeline Hadoop pada lingkungan Windows.

### 1. Hadoop Cluster Setup

```powershell
.\scripts\setup_hadoop.ps1
```

Script menyiapkan image Hadoop 3.4.2, permission persistent volume, inisialisasi NameNode apabila penyimpanan masih kosong, serta menjalankan layanan Hadoop.

NameNode yang sudah memiliki metadata tidak diformat ulang.

### 2. Verify Hadoop Services

```powershell
docker compose ps
```

Layanan Hadoop yang digunakan:

| Service | Image |
|---|---|
| NameNode | apache/hadoop:3.4.2 |
| DataNode | apache/hadoop:3.4.2 |
| ResourceManager | apache/hadoop:3.4.2 |
| NodeManager | apache/hadoop:3.4.2 |

Web interface:

| Interface | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |

### 3. Data Ingestion

```powershell
.\scripts\ingest_data.ps1
```

Dataset disimpan pada direktori HDFS:

```text
/user/hadoop/raw/
├── amazon-purchases.csv
└── survey.csv
```

### 4. MapReduce Processing

```powershell
.\scripts\run_mapreduce.ps1
```

Program MapReduce menggunakan Python melalui Hadoop Streaming untuk menghitung jumlah catatan pembelian berdasarkan kategori produk.

Hasil pengolahan disimpan pada:

```text
/user/hadoop/output/category_count/
├── _SUCCESS
└── part-00000
```

Script tidak menimpa direktori output yang sudah tersedia.

### 5. Export MapReduce Results

```powershell
.\scripts\export_results.ps1
```

Hasil agregasi diekspor ke:

```text
mapreduce/results/
├── category_count.tsv
└── top_10_categories.csv
```

Script juga melakukan validasi total record hasil agregasi terhadap jumlah record dataset asli.

### 6. Stop and Restart Hadoop

Untuk menghentikan seluruh layanan Compose (termasuk Spark jika berjalan):

```powershell
docker compose stop
```

Untuk menjalankan kembali Hadoop:

```powershell
docker compose start namenode
```

Pastikan NameNode dapat diakses:

```powershell
docker compose exec namenode hdfs dfs -ls /
```

Kemudian jalankan layanan lainnya:

```powershell
docker compose start datanode resourcemanager nodemanager
```

Periksa kondisi layanan dan dataset:

```powershell
docker compose ps
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

### 7. Apache Spark Setup

Jalankan dari root repository yang memuat konfigurasi Spark terbaru. Pastikan HDFS telah diinisialisasi, DataNode aktif, dan data mentah sudah tersedia melalui tahap Data Ingestion.

```powershell
docker compose up -d namenode datanode spark-master spark-worker
docker compose ps
docker compose exec namenode hdfs dfsadmin -safemode get
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

| Service | Image | Konfigurasi |
|---|---|---|
| `spark-master` | `spark:3.5.9-python3` | Standalone Master, port 7077 |
| `spark-worker` | `spark:3.5.9-python3` | 2 core, 1 GiB memory |

Web interface: [Spark Master](http://localhost:8080) dan [Spark Worker](http://localhost:8081). Direktori `jobs/` dipasang pada `/opt/jobs` di kedua container Spark.

Jika hanya menjalankan Spark standalone dan tidak ada job MapReduce aktif, ResourceManager dan NodeManager dapat dihentikan sementara untuk menghemat RAM:

```powershell
docker compose stop resourcemanager nodemanager
```

Jalankan kembali kedua layanan dengan `docker compose start resourcemanager nodemanager` sebelum menjalankan MapReduce. Spark menggunakan HDFS untuk penyimpanan, tetapi tidak menggunakan YARN sebagai pengelola eksekusi pada konfigurasi ini.

### 8. Run Spark Processing

Jalankan job berikut secara berurutan. Fungsi PowerShell ini menggunakan konfigurasi yang berhasil digunakan pada tahap preprocessing anggota 2 dan analisis anggota 3 (driver 512 MiB, executor 768 MiB, 2 core, 8 shuffle partitions).

```powershell
function Invoke-SparkJob {
    param([string]$Job)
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
      "/opt/jobs/$Job"
    if ($LASTEXITCODE -ne 0) {
        throw "Spark job gagal: $Job"
    }
}
```

```powershell
Invoke-SparkJob "00_test_spark_hdfs.py"
Invoke-SparkJob "01_exploration.py"
Invoke-SparkJob "01b_eda_visualization.py"
docker compose cp spark-master:/tmp/eda_visualization.html ".\docs\eda_visualization.html"
Invoke-SparkJob "02_preprocessing.py"
Invoke-SparkJob "03_join_data.py"
```

Pastikan setiap job dan validasinya berhasil sebelum melanjutkan. Job preprocessing dan integrasi menggunakan mode `overwrite` untuk direktori hasil masing-masing; jangan menjalankan ulang apabila hasil tersebut sedang digunakan anggota lain tanpa koordinasi. File mentah dan output MapReduce tidak ditimpa.

### 9. Validate Final Dataset

```powershell
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/clean
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/clean/data_gabungan
docker compose exec namenode hdfs dfs -du -s -h /user/hadoop/clean/data_gabungan
docker compose exec namenode hdfs fsck /user/hadoop/clean/data_gabungan -files -blocks
```

Target: tiga file Parquet, `_SUCCESS`, 136,7 MiB, status `HEALTHY`, missing blocks = 0, corrupt blocks = 0. Rincian hasil dan bukti tersedia di [Spark Processing](docs/spark_processing.md).

### 10. Prepare Business Analytics

Dataset akhir dibaca sebagai satu DataFrame dari direktori HDFS, bukan dari satu file part:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Amazon Business Analytics").getOrCreate()
df = spark.read.parquet("hdfs://namenode:8020/user/hadoop/clean/data_gabungan")
df.createOrReplaceTempView("amazon_purchases")
```

Anggota 3 dapat menggunakan hasil integrasi dari langkah 8–9 atau paket `data_gabungan.zip` yang disediakan melalui penyimpanan bersama kelompok. Untuk paket tersebut, ikuti [Panduan Anggota 3](docs/panduan_anggota_3.md) untuk ekstraksi dan ingestion ke HDFS. Jangan mengulang preprocessing jika dataset gabungan telah tersedia dan tervalidasi.

Pada laptop anggota 3, SHA256 paket telah cocok dengan checksum serah terima. Paket berukuran 122.726.628 byte, dengan SHA256:

```text
36DEF8EFE83EA34120B5D6304B968B7B38037F6E6BCA6A805E4E4845703FD2FD
```

Pastikan NameNode, DataNode, Spark Master, dan Spark Worker aktif, NameNode keluar dari safe mode, dan Spark Worker terdaftar. Definisikan fungsi `Invoke-SparkJob` pada langkah 8 di sesi PowerShell yang sama, kemudian jalankan script validasi yang sudah tersedia di repository:

```powershell
Invoke-SparkJob "verify_integrated_input.py"
Invoke-SparkJob "validate_integrated_quality.py"
```

Target validasi: 1.810.793 catatan, 19 atribut, 5.026 responden, 1.971.309 unit, total nilai USD 43.125.629,76, dan periode 2018–2022. Hentikan proses jika validasi gagal.

### 11. Run Business Analytics

Periksa dahulu output HDFS:

```powershell
docker compose exec namenode hdfs dfs -ls /user/hadoop/output
```

Script analisis dan ekspor memakai mode `errorifexists` sehingga tidak menimpa output yang sudah tersedia. Jalankan Q1–Q6 hanya jika direktori hasil analisis belum ada. Jika hasil sebelumnya lengkap dan masih digunakan, lewati Q1–Q6 dan jalankan validasi pada langkah 12. Untuk reproduksi penuh, koordinasikan pemindahan hasil lama dari `/user/hadoop/output/analysis` dan `/user/hadoop/output/visualization` ke direktori backup HDFS yang unik terlebih dahulu. Jangan menghapus dataset input, volume HDFS, atau hasil anggota lain. Jika hanya sebagian output tersedia, periksa dan amankan hasil parsial sebelum menjalankan ulang.

```powershell
Invoke-SparkJob "11_analysis_q1_age_category.py"
Invoke-SparkJob "12_analysis_q2_income.py"
Invoke-SparkJob "13_analysis_q3_gender.py"
Invoke-SparkJob "14_analysis_q4_purchase_trends.py"
Invoke-SparkJob "15_analysis_q5_age_income.py"
Invoke-SparkJob "16_analysis_q6_region_income.py"
```

Jalankan setiap job secara berurutan dan hentikan proses apabila salah satu job gagal.

### 12. Validate Analytics and Export CSV

```powershell
Invoke-SparkJob "17_validate_analysis_outputs.py"
docker compose exec namenode hdfs fsck /user/hadoop/output/analysis -files -blocks
```

Target hasil: 14 tabel Parquet, total 223.864 baris agregat, dan status HDFS `HEALTHY`. Jumlah baris agregat bukan jumlah catatan pembelian pada dataset sumber.

Jika direktori `/user/hadoop/output/visualization` belum tersedia, jalankan:

```powershell
Invoke-SparkJob "18_export_visualization_csv.py"
```

Jika hasil ekspor sudah tersedia, gunakan hasil tersebut setelah memastikan konsisten dengan hasil analisis yang digunakan. Jangan mencampurkan hasil dari dua eksekusi berbeda.

```powershell
docker compose exec namenode hdfs dfs -ls /user/hadoop/output/visualization
docker compose exec namenode hdfs fsck /user/hadoop/output/visualization -files -blocks
```

Target: 14 direktori ekspor, masing-masing berisi satu file `part-*.csv` dengan header dan `_SUCCESS`, total 379 baris data. Hasil agregat tersebut merupakan input notebook visualisasi.

### 13. Copy CSV to Local Storage

Jika hanya ingin menjalankan visualisasi dengan CSV yang tersedia di repository, langkah ini dapat dilewati. Untuk mengambil hasil ekspor baru dari HDFS, gunakan nama direktori hasil yang terlihat pada langkah 12. Contoh di bawah menggunakan nama direktori yang sama dengan nama CSV tanpa ekstensi.

Simpan hasil penyalinan pada folder sementara yang terpisah agar CSV lama tidak tertimpa. Jalankan dari root repository:

```powershell
$names = @(
    "q1_age_coverage", "q1_age_category_top5",
    "q2_income_summary",
    "q3_gender_summary", "q3_gender_category_top5",
    "q4_annual_summary", "q4_age_trend", "q4_income_trend",
    "q5_segment_summary", "q5_spending_top10", "q5_frequency_top10",
    "q6_segment_summary", "q6_category_top5", "q6_spending_top10"
)

$stamp = [guid]::NewGuid().ToString("N")
$target = ".\output\csv_export_$stamp"
$remote = "/tmp/abd_csv_$stamp"
New-Item -ItemType Directory -Path $target -ErrorAction Stop | Out-Null
docker compose exec -T namenode mkdir $remote
if ($LASTEXITCODE -ne 0) { throw "Gagal membuat folder sementara" }

foreach ($name in $names) {
    $source = "/user/hadoop/output/visualization/$name/part-*.csv"
    docker compose exec -T namenode hdfs dfs -get $source "$remote/$name.csv"
    if ($LASTEXITCODE -ne 0) { throw "Gagal mengambil $name dari HDFS" }
    docker compose cp "namenode:${remote}/$name.csv" (Join-Path $target "$name.csv")
    if ($LASTEXITCODE -ne 0) { throw "Gagal menyalin $name ke lokal" }
}

Get-ChildItem $target -File -Filter "*.csv" | Measure-Object -Property Length -Sum
```

Jika nama direktori di HDFS berbeda, sesuaikan `$source` berdasarkan daftar aktual sebelum menjalankan perintah. Pastikan 14 CSV lengkap, memiliki header yang benar, dan konsisten dengan hasil analisis. Ukuran total pada eksekusi anggota 3 adalah 37.623 byte. Bandingkan checksum file lokal dengan file sementara pada NameNode (misalnya `Get-FileHash` dan `sha256sum`) sebelum menggunakan hasil baru. Setelah pemeriksaan, salin CSV tervalidasi ke `output/csv/`; amankan CSV lama terlebih dahulu jika ada. Folder sementara pada container dapat dibersihkan setelah salinan berhasil diperiksa.

### 14. Run Business Visualization

Visualisasi dijalankan pada Python lokal, bukan pada container Spark. Jika 14 CSV agregat sudah tersedia di `output/csv/`, Docker tidak perlu berjalan untuk langkah ini.

Pada environment baru, siapkan library menggunakan Python 3.10 yang sesuai:

```powershell
python --version
python -m pip install -r requirements-visualization.txt
code ".\notebooks\visualization.ipynb"
```

Pilih kernel Python yang sesuai di VS Code dengan ekstensi Python dan Jupyter. Jalankan seluruh cell dari awal menggunakan Restart Kernel and Run All Cells. Notebook membaca 14 CSV (379 baris agregat) dan menyimpan 16 grafik PNG dengan pengaturan 300 DPI pada `output/figures/`. Periksa bahwa seluruh cell berhasil dijalankan dan tidak terdapat error. Notebook akan menyimpan ulang grafik dengan nama yang sama; amankan grafik sebelumnya jika diperlukan.

Versi software, library, resource, dan kendala teknis tersedia pada [Dokumentasi Environment Anggota 3](docs/environment_anggota_3.md). Rangkuman hasil serta rekomendasi tersedia pada [Business Insights](docs/business_insights.md).

Job individual, penyalinan CSV, dan notebook telah berhasil dijalankan pada environment anggota 3. Rangkaian perintah ringkas di README ini, termasuk loop penyalinan CSV, belum diuji sebagai satu pipeline pada perangkat baru.

### Important Notes

- Hadoop menggunakan Docker persistent volumes untuk penyimpanan metadata NameNode dan blok data DataNode.
- Jangan menjalankan `docker compose down -v` apabila ingin mempertahankan data HDFS.
- Format NameNode hanya dilakukan pada inisialisasi penyimpanan baru.
- Mapper dan reducer menggunakan Python 2.7.5 bawaan image Hadoop, sedangkan validasi dataset dan ringkasan hasil menggunakan Python 3 lokal.
- Seluruh script otomatisasi telah lolos pemeriksaan sintaks dan pengujian eksekusi pada environment Hadoop yang sudah terinisialisasi.
- Pengujian persistensi HDFS berhasil dilakukan melalui proses stop dan start container dengan hasil checksum yang identik.
- Pengujian instalasi dari volume kosong pada environment baru masih diperlukan.

## MapReduce Results

Hasil berikut menggunakan seluruh dataset pembelian mentah, sebelum pembatasan periode 2018–2022 pada tahap Spark.

Implementasi Hadoop MapReduce dilakukan melalui Hadoop Streaming dengan job bernama `Amazon_Category_Count`.

### Processing Summary

| Indikator | Hasil |
|---|---:|
| Job Status | SUCCEEDED |
| Map Progress | 100% |
| Reduce Progress | 100% |
| Valid Records | 1.850.717 |
| Missing Category | 89.458 |
| Missing Category Percentage | 4,83% |
| Output Category Groups | 1.872 |
| Total Aggregated Records | 1.850.717 |
| Record Count Difference | 0 |

Seluruh catatan pembelian berhasil dipertahankan dalam proses agregasi. Kategori yang tidak memiliki nilai dikelompokkan sebagai `Unknown`.

### Top 10 Product Categories

| Rank | Category | Purchase Records | Percentage |
|---:|---|---:|---:|
| 1 | ABIS_BOOK | 87.619 | 4,73% |
| 2 | PET_FOOD | 38.256 | 2,07% |
| 3 | GIFT_CARD | 27.734 | 1,50% |
| 4 | SHIRT | 27.267 | 1,47% |
| 5 | NUTRITIONAL_SUPPLEMENT | 26.913 | 1,45% |
| 6 | ELECTRONIC_CABLE | 18.268 | 0,99% |
| 7 | HEALTH_PERSONAL_CARE | 16.625 | 0,90% |
| 8 | MEDICATION | 16.185 | 0,87% |
| 9 | PANTS | 15.944 | 0,86% |
| 10 | CELLULAR_PHONE_CASE | 15.370 | 0,83% |

Kategori `Unknown` tidak dimasukkan dalam peringkat kategori produk, tetapi tetap diperhitungkan dalam total record.

Persentase dihitung berdasarkan keseluruhan 1.850.717 catatan pembelian.

### Initial Findings

Kategori ABIS_BOOK memiliki jumlah catatan pembelian tertinggi, yaitu 87.619 record atau 4,73% dari keseluruhan data. Kategori tersebut diikuti oleh PET_FOOD dan GIFT_CARD.

Hasil MapReduce memberikan gambaran awal mengenai distribusi pembelian berdasarkan kategori produk sebelum dilakukan analisis lebih lanjut berdasarkan karakteristik demografis menggunakan Apache Spark.

### Result Files

- [Category Count](mapreduce/results/category_count.tsv)
- [Top 10 Product Categories](mapreduce/results/top_10_categories.csv)

## Apache Spark Processing

Tahap pengolahan menggunakan Apache Spark 3.5.9 telah berhasil dijalankan dalam mode standalone. Proses mencakup pengujian koneksi HDFS, EDA, preprocessing, feature engineering, penyimpanan Parquet, integrasi, dan validasi akhir.

### 1. Exploratory Data Analysis

Data CSV dibaca sebagai string dengan konfigurasi `header=True`, `inferSchema=False`, `quote='"'`, dan `escape='"'` untuk menjaga ketepatan pembacaan judul produk yang mengandung tanda kutip. Hasil EDA awal menggunakan seluruh dataset mentah.

| Indikator | Hasil |
|---|---:|
| Data pembelian | 1.850.717 × 8 |
| Data survei | 5.027 × 23 |
| Kelebihan baris identik pembelian | 11.624 (0,63%) |
| ID pembelian tanpa pasangan survei | 0 |
| Tanggal minimum | 2018-01-01 |
| Tanggal maksimum | 2024-08-15 |
| Tanggal, harga, dan quantity tidak valid | 0 |

| Tahun | Catatan pembelian | Ruang lingkup analisis |
|---|---:|---|
| 2018 | 225.465 | Dipertahankan |
| 2019 | 266.016 | Dipertahankan |
| 2020 | 409.212 | Dipertahankan |
| 2021 | 467.870 | Dipertahankan |
| 2022 | 442.230 | Dipertahankan |
| 2023 | 39.923 | Dikecualikan |
| 2024 | 1 | Dikecualikan |

Sebanyak 39.924 catatan dikeluarkan dari dataset analisis karena pembatasan periode dan keterbatasan kesetaraan cakupan tahun 2023–2024, bukan karena tanggalnya salah. Sebanyak 97,84% catatan dipertahankan. Lima grafik EDA mencakup distribusi tahun, kategori produk, usia, pendapatan, dan pendidikan. Hasil grafik tersedia dalam [EDA Visualization](docs/eda_visualization.html) (unduh dan buka di browser) serta screenshot [30f](docs/screenshots/30f_year_visualization.png) hingga [30j](docs/screenshots/30j_education_visualization.png).

### 2. Data Cleaning and Preprocessing

| Atribut | Missing mentah | Missing setelah filtering | Penanganan |
|---|---:|---:|---|
| Category | 89.458 | 89.235 | `Unknown` |
| Shipping Address State | 87.812 | 85.834 | `Unknown` |
| Title | 89.740 | 89.506 | Null dipertahankan |
| Product Code | 973 | 963 | Null dipertahankan |
| Order Date, Unit Price, Quantity, Survey ResponseID | 0 | 0 | Konversi tipe atau pertahankan ID |

Missing value dinormalisasi dari null, teks kosong/whitespace, atau literal NULL. Kategori dan wilayah pengiriman yang tidak diketahui ditandai secara eksplisit agar catatan pembelian yang masih valid tidak hilang. Judul dan kode produk tidak diimputasi karena identitasnya tidak diketahui. Sebanyak 11.361 kelebihan baris identik setelah filtering dipertahankan karena tidak ada Order ID; nilai ekstrem juga dipertahankan karena belum terbukti sebagai kesalahan. Tidak ada penghapusan baris tambahan pada tahap cleaning.

Tanggal diubah menjadi Date, harga menjadi Decimal(12,2), quantity menjadi Integer, dan nama atribut distandarisasi dengan `snake_case`. Data survei diseleksi dari 23 menjadi 9 atribut (ID dan 8 atribut tambahan), tanpa menghapus responden. Jawaban `Prefer not to say` dipertahankan sebagai kategori non-pengungkapan informasi.

### 3. Feature Engineering

| Atribut | Tipe | Definisi |
|---|---|---|
| `year` | Integer | Tahun dari `order_date` |
| `month` | Integer | Bulan dari `order_date` |
| `purchase_value` | Decimal(23,2) | `unit_price × quantity` |

Seluruh atribut baru lolos validasi. Hasil preprocessing disimpan sebagai Parquet dengan kompresi Snappy.

| Dataset bersih | Dimensi | HDFS | Ukuran |
|---|---|---|---:|
| Purchases | 1.810.793 × 11 | `/user/hadoop/clean/purchases` | 136,5 MiB |
| Survey | 5.027 × 9 | `/user/hadoop/clean/survey` | 102 KiB |

### 4. Data Integration

Data pembelian menjadi tabel utama pada Left Join dengan `survey_response_id` sebagai kunci relasi many-to-one. Tabel survei yang lebih kecil dikirim melalui Broadcast Join untuk mengurangi shuffle pada join. Satu responden tidak memiliki catatan pembelian pada periode 2018–2022 dan tetap disimpan dalam tabel survei bersih.

| Indikator | Sebelum join | Sesudah join |
|---|---:|---:|
| Catatan pembelian | 1.810.793 | 1.810.793 |
| Jumlah atribut | 11 | 19 |
| Responden unik | 5.026 | 5.026 |
| Total quantity | 1.971.309 | 1.971.309 |
| Total nilai pembelian (USD) | 43.125.629,76 | 43.125.629,76 |
| Catatan tanpa pasangan survei (pemeriksaan kecocokan) | 0 | 0 |

Seluruh catatan pembelian memiliki pasangan survei (100%). Tidak ditemukan missing value pada delapan atribut tambahan. Jumlah baris, total nilai, quantity, dan jumlah responden tetap konsisten.

### 5. Final Integrated Dataset

| Indikator | Hasil tervalidasi |
|---|---|
| Dimensi | **1.810.793 baris × 19 atribut** |
| Responden unik | 5.026 |
| Periode | 2018-01-01 – 2022-12-31 |
| Total unit | 1.971.309 |
| Total nilai pembelian tercatat | USD 43.125.629,76 |
| Rata-rata nilai per catatan | USD 23,815881 |
| Format | Parquet + Snappy |
| HDFS path | `/user/hadoop/clean/data_gabungan` |
| Ukuran | 143.289.561 byte (136,7 MiB) |
| File | 3 file Parquet dan `_SUCCESS` |
| HDFS fsck | HEALTHY; 3 blok, missing/corrupt blocks = 0 |

Pembacaan kembali Parquet mengonfirmasi jumlah baris, atribut, tipe data, jumlah responden, total nilai pembelian, quantity, periode, dan kelengkapan atribut demografi. HDFS menggunakan replication factor 1 pada satu DataNode; tidak menyediakan redundansi antarnode.

Dataset telah diekspor ke folder lokal `data/processed/data_gabungan` dengan jumlah dan ukuran file yang sama dengan HDFS. Paket `data_gabungan.zip` berhasil dibuat (122.726.628 byte); paket disediakan melalui penyimpanan bersama kelompok, tidak diunggah ke GitHub. Paket telah diterima dan diverifikasi oleh anggota 3 melalui SHA256, pemeriksaan hasil ekstraksi, validasi HDFS, dan pembacaan ulang menggunakan Spark. Jumlah catatan, atribut, responden, quantity, nilai pembelian, serta periode analisis sesuai dengan hasil integrasi.

Dokumentasi lebih lengkap: [Spark Processing](docs/spark_processing.md), [Data Quality Report](docs/data_quality_report.md), [Data Dictionary](docs/data_dictionary.md), dan [Panduan Anggota 3](docs/panduan_anggota_3.md).

## Apache Kafka and Spark Structured Streaming

Sebagai pengembangan tambahan dari batch processing, proyek ini mengimplementasikan Apache Kafka dan Spark Structured Streaming untuk melakukan simulasi pemrosesan data pembelian secara streaming.

### 1. Technology Stack

| Teknologi | Versi | Fungsi |
|---|---|---|
| Apache Kafka | 3.9.1 | Message broker |
| Apache Spark | 3.5.9 | Structured Streaming |
| Spark Kafka Connector | 3.5.9 | Integrasi Kafka dan Spark |
| Apache Cassandra | 5.0.9 | NoSQL database |
| Spark Cassandra Connector | 3.5.1 | Integrasi Spark dan Cassandra |

### 2. Streaming Data Preparation

Sebanyak 100.000 catatan pembelian diambil dari dataset gabungan tanpa melakukan replikasi record untuk memenuhi jumlah event.

Data disimpan dalam format JSON Lines dengan enam atribut pada saat pengiriman ke Kafka:

- `event_id`
- `order_date`
- `category`
- `quantity`
- `purchase_value`
- `event_timestamp`

Atribut `event_timestamp` menunjukkan waktu simulasi pengiriman event, sedangkan `order_date` tetap menyimpan tanggal pembelian asli.

### 3. Apache Kafka Implementation

| Parameter | Hasil |
|---|---:|
| Topic | `amazon-purchases` |
| Jumlah partition | 3 |
| Replication factor | 1 |
| Target event | 100.000 |
| Event berhasil dikirim | 100.000 |
| Partition 0 | 33.799 |
| Partition 1 | 33.416 |
| Partition 2 | 32.785 |
| Durasi pengiriman | 100,05 detik |
| Selisih jumlah event | 0 |

Seluruh event berhasil dikirim ke Kafka dan dibaca kembali oleh Apache Spark.

### 4. Spark Structured Streaming

Spark Structured Streaming membaca data dari Kafka menggunakan micro-batch processing dan melakukan agregasi berdasarkan kategori produk dalam window berdurasi satu menit.

Konfigurasi yang digunakan:

| Parameter | Konfigurasi |
|---|---|
| Execution mode | Local [2] |
| Trigger | Available Now |
| Output mode | Complete |
| Maximum offsets per trigger | 20.000 |
| Window duration | 1 menit |
| Time zone | UTC |
| Checkpoint | Local persistent storage |
| Output format | Parquet |

Hasil pemrosesan:

| Indikator | Hasil |
|---|---:|
| Total event | 100.000 |
| Jumlah micro-batch | 6 |
| Jumlah window | 2 |
| Jumlah kategori, termasuk Unknown | 1.603 |
| Jumlah baris agregasi | 3.032 |
| Total quantity | 108.151 |
| Total purchase value | USD 2.372.748,39 |

### 5. Window Aggregation Results

| Window (UTC) | Event | Quantity | Purchase Value (USD) |
|---|---:|---:|---:|
| 08:51–08:52 | 50.000 | 53.855 | 1.166.517,48 |
| 08:52–08:53 | 50.000 | 54.296 | 1.206.230,91 |
| **Total** | **100.000** | **108.151** | **2.372.748,39** |

Hasil agregasi disimpan dalam format Parquet pada direktori `data/streaming/window_results`.

Waktu pada window merupakan waktu simulasi pengiriman tanggal 10 Desember 2026, bukan waktu pembelian asli di Amazon.

## Apache Cassandra Implementation

Apache Cassandra digunakan sebagai penyimpanan NoSQL untuk hasil agregasi Spark Structured Streaming.

### 1. Database Design

| Komponen | Konfigurasi |
|---|---|
| Cluster | `uas-cluster` |
| Data center | `datacenter1` |
| Keyspace | `uas` |
| Table | `ringkasan_per_menit` |
| Partition key | `category` |
| Clustering key | `window_start` |
| Replication factor | 1 |

### 2. Data Storage and Validation

Seluruh hasil agregasi Parquet dimasukkan ke Cassandra menggunakan Spark Cassandra Connector. Data kemudian dibaca kembali dan dibandingkan dengan data sumber.

| Indikator | Parquet | Cassandra |
|---|---:|---:|
| Total rows | 3.032 | 3.032 |
| Unique primary key | 3.032 | 3.032 |
| Total event | 100.000 | 100.000 |
| Total quantity | 108.151 | 108.151 |
| Total purchase value (USD) | 2.372.748,39 | 2.372.748,39 |
| Invalid rows | 0 | 0 |

Hasil pemeriksaan menunjukkan tidak terdapat baris yang hilang maupun berbeda setelah penyeragaman tipe data.

### 3. CQL Query Results

Pengujian Cassandra dilakukan menggunakan Cassandra Query Language (CQL), mencakup penghitungan jumlah baris, agregasi nilai pembelian, pencarian berdasarkan kategori, serta pencarian berdasarkan rentang waktu.

Contoh hasil query kategori ABIS_BOOK:

| Window (UTC) | Event | Quantity | Purchase Value (USD) |
|---|---:|---:|---:|
| 08:51–08:52 | 2.210 | 2.294 | 33.621,97 |
| 08:52–08:53 | 2.449 | 2.505 | 36.729,78 |
| **Total** | **4.659** | **4.799** | **70.351,75** |

### 4. Implementation Notes

Implementasi streaming dilakukan menggunakan replay data historis, bukan akses terhadap transaksi Amazon secara langsung.

Untuk menyesuaikan keterbatasan sumber daya komputer, Kafka, Spark, dan Cassandra dijalankan secara bertahap. Hasil Structured Streaming disimpan terlebih dahulu dalam format Parquet sebelum dimasukkan ke Cassandra.

Konfigurasi single-node dan replication factor 1 digunakan untuk kebutuhan demonstrasi akademik, bukan untuk sistem produksi.

### 5. Additional Programs

| File | Fungsi |
|---|---|
| `04_prepare_streaming_events.py` | Persiapan event |
| `04b_create_event_manifest.py` | Pembuatan manifest validasi |
| `05_kafka_producer.py` | Pengiriman event ke Kafka |
| `06_validate_kafka_events.py` | Validasi koneksi dan event Kafka |
| `07_structured_streaming.py` | Window aggregation |
| `08_create_cassandra_schema.cql` | Pembuatan keyspace dan tabel |
| `09_save_to_cassandra.py` | Penyimpanan dan validasi Cassandra |
| `10_validate_cassandra.cql` | Pengujian query CQL |

### 6. Documentation and Execution Guide

Panduan lengkap konfigurasi, tahapan eksekusi, hasil pengujian, dokumentasi screenshot, dan batasan implementasi tersedia pada:

- [Streaming and Cassandra Documentation](docs/streaming_and_cassandra.md)
- [System Architecture](docs/system_architecture.md)

Implementasi awal telah berhasil diuji. Penyesuaian kode menggunakan event manifest dilakukan setelah pengujian tersebut dan telah lolos pemeriksaan syntax Python, tetapi belum diuji ulang secara end-to-end.

---

## Business Insights

Analisis enam pertanyaan bisnis telah diselesaikan menggunakan Spark DataFrame API dan Spark SQL terhadap dataset gabungan periode 2018–2022. Hasil analisis disimpan di HDFS dan hasil agregasi kecil digunakan untuk visualisasi lokal.

### 1. Analytics Results and Validation

| Pertanyaan bisnis | Tabel Parquet | Grafik | Temuan utama |
|---|---:|---:|---|
| Q1 — Usia dan kategori produk | 2 | 2 | ABIS_BOOK menempati peringkat pertama pada seluruh kelompok usia. Proporsi tertinggi terdapat pada usia 18–24 tahun (6,84%). PET_FOOD berada pada peringkat kedua pada kelompok usia 35 tahun ke atas. |
| Q2 — Pendapatan dan pengeluaran | 1 | 2 | Pada kelompok yang mengungkapkan pendapatan, rata-rata pengeluaran dan frekuensi pembelian meningkat seiring kelompok pendapatan. Kelompok pendapatan USD 150.000 atau lebih memiliki rata-rata pengeluaran USD 13.957,31 dan 530,60 catatan per responden selama periode analisis. |
| Q3 — Gender | 2 | 3 | Kelompok perempuan memiliki rata-rata pengeluaran USD 8.929,19 dan 407,00 catatan per responden, tertinggi pada sampel. ABIS_BOOK menempati peringkat pertama pada kelompok perempuan, laki-laki, dan lainnya yang ditampilkan dalam grafik kategori. |
| Q4 — Tren tahunan | 3 | 4 | Jumlah catatan dan total pengeluaran meningkat hingga 2021 (467.870 catatan; USD 11.120.069,65), lalu menurun pada 2022. Kelompok usia 45–54 tahun memiliki rata-rata frekuensi tertinggi setiap tahun. |
| Q5 — Usia dan pendapatan | 3 | 3 | Di antara segmen yang memenuhi syarat ranking, usia 45–54 tahun dengan pendapatan USD 150.000 atau lebih (90 responden) berada di posisi pertama pada kedua metrik: USD 16.722,18 dan 631,91 catatan per responden. |
| Q6 — Wilayah dan pendapatan | 3 | 2 | ABIS_BOOK menempati peringkat pertama pada lima segmen besar yang ditampilkan. Massachusetts dengan pendapatan USD 150.000 atau lebih (20 responden) memiliki rata-rata pengeluaran tertinggi di antara segmen yang memenuhi syarat ranking, sebesar USD 18.473,89. |
| **Total** | **14** | **16** | |

| Indikator validasi | Hasil |
|---|---:|
| Tabel Parquet agregat | 14 |
| Total baris tabel Parquet agregat | 223.864 |
| CSV untuk visualisasi | 14 |
| Total baris CSV (tanpa header) | 379 |
| Checksum salinan CSV yang sesuai | 14 dari 14 |
| Notebook visualisasi | 1 |
| Grafik PNG | 16 |
| Status HDFS pada hasil analisis dan ekspor | HEALTHY |
| Error pada eksekusi notebook terakhir | 0 |

Hasil validasi analisis mencakup kelengkapan tabel, konsistensi agregasi terhadap dataset sumber, kunci agregasi, serta aturan penyajian dan ranking. Hasil tersebut tidak merupakan pengujian independen pada perangkat lain.

### 2. Output and Visualization

| Output | Lokasi |
|---|---|
| Dataset gabungan | `/user/hadoop/clean/data_gabungan` (HDFS) |
| Hasil analisis Parquet | `/user/hadoop/output/analysis` (HDFS) |
| Hasil ekspor CSV | `/user/hadoop/output/visualization` (HDFS) |
| CSV lokal | [output/csv/](output/csv/) |
| Notebook | [visualization.ipynb](notebooks/visualization.ipynb) |
| Grafik PNG | [output/figures/](output/figures/) |

Contoh grafik untuk masing-masing pertanyaan bisnis:

- Q1: [Preferensi kategori berdasarkan usia](output/figures/q1_02_top5_category_by_age.png)
- Q2: [Rata-rata pengeluaran berdasarkan pendapatan](output/figures/q2_01_avg_spending_by_income.png)
- Q3: [Rata-rata frekuensi berdasarkan gender](output/figures/q3_03_avg_purchase_frequency_by_gender.png)
- Q4: [Tren pembelian tahunan](output/figures/q4_01_annual_purchase_trends.png)
- Q5: [Heatmap usia dan pendapatan](output/figures/q5_01_age_income_heatmaps.png)
- Q6: [Peringkat pengeluaran wilayah dan pendapatan](output/figures/q6_02_top10_spending_by_region_income.png)

### 3. Interpretation and Business Recommendations

- Preferensi ABIS_BOOK yang konsisten dapat menjadi dasar pengujian promosi lintas usia, sedangkan kategori lain seperti PET_FOOD dapat dipertimbangkan untuk penawaran yang lebih spesifik.
- Perbedaan pengeluaran dan frekuensi berdasarkan pendapatan dapat digunakan sebagai pertimbangan segmentasi penawaran, dengan menguji respons terhadap produk premium atau promosi harga yang lebih terjangkau.
- Perbedaan pola menurut gender, wilayah, dan kombinasi demografi dapat mendukung pengujian personalisasi dengan mempertimbangkan riwayat pembelian serta ukuran sampel.
- Tren tahunan dapat digunakan sebagai masukan untuk perencanaan permintaan, bukan sebagai prediksi pasti. Segmen dengan rata-rata pengeluaran tinggi dapat dipertimbangkan sebagai kandidat pilot sebelum perluasan strategi bisnis.

Perbandingan preferensi kategori menggunakan proporsi catatan dengan kategori diketahui dalam masing-masing kelompok. Cakupan `Unknown` dilaporkan secara terpisah, tetapi catatan tersebut tetap masuk perhitungan total pengeluaran dan frekuensi. Frekuensi berarti jumlah catatan pembelian, bukan jumlah pesanan unik. Pengeluaran dan frekuensi dibandingkan per responden (per responden aktif untuk analisis tahunan). Analisis wilayah menggunakan `residence_state`, bukan `shipping_state`.

Untuk penyajian segmen gabungan dan kategori yang memerlukan pembatasan, minimum 10 responden digunakan sebagai aturan awal. Kelompok yang tidak mengungkapkan pendapatan tetap dapat ditampilkan secara terpisah apabila memenuhi batas minimum, tetapi tidak masuk ranking pendapatan. Batas minimum tersebut bukan jaminan keterwakilan statistik atau anonimitas. Temuan Q5 dan Q6 perlu dibaca bersama jumlah responden; segmen berpengeluaran tinggi belum tentu memiliki pasar terbesar.

Interpretasi bersifat deskriptif, bukan bukti hubungan sebab-akibat. Rekomendasi, KPI evaluasi, dan keterbatasan lengkap tersedia pada [Business Insights dan Rekomendasi Bisnis](docs/business_insights.md).

## Project Progress

| Tahapan | Status |
|---|---|
| Dataset Preparation and Validation | Completed |
| Hadoop Infrastructure Setup | Completed |
| HDFS and YARN Testing | Completed |
| Data Ingestion | Completed |
| Hadoop MapReduce Processing | Completed |
| MapReduce Result Validation | Completed |
| Hadoop Automation Scripts | Execution Tested |
| HDFS Persistence Testing | Completed |
| Apache Spark Setup and HDFS Connection | Completed |
| Exploratory Data Analysis | Completed |
| EDA Visualization | Completed |
| Data Cleaning and Feature Engineering | Completed |
| Data Integration and Parquet Validation | Completed |
| Dataset Export and ZIP Packaging | Completed |
| Apache Kafka Setup | Completed |
| Streaming Event Preparation | Completed |
| Kafka Producer and Consumer Testing | Completed |
| Kafka Event Production (100,000 Events) | Completed |
| Spark Kafka Connector and Data Validation | Completed |
| Spark Structured Streaming | Completed |
| Window Aggregation and Checkpointing | Completed |
| Apache Cassandra Setup | Completed |
| Cassandra Keyspace and Table Design | Completed |
| Spark Cassandra Integration | Completed |
| Cassandra Data Integrity Validation | Completed |
| CQL Query Validation | Completed |
| Event Manifest and Reproducibility Improvements | Syntax Tested |
| Streaming and Cassandra Documentation | Completed |
| Dataset Handover and Recipient Verification | Completed |
| Spark SQL and Business Analytics (Q1–Q6) | Completed |
| Analytical Parquet and CSV Validation | Completed |
| Business Visualization and Recommendations | Completed |
| Analysis Environment Documentation | Completed |
| Integration of Member 3 into GitHub | In Progress |
| Final Report and Presentation | In Progress |

## Documentation

Dokumentasi pendukung proyek tersedia pada:

- [Dataset Documentation](docs/dataset_documentation.md)
- [System Architecture](docs/system_architecture.md)
- [Spark Processing](docs/spark_processing.md)
- [Streaming and Cassandra Documentation](docs/streaming_and_cassandra.md)
- [Data Quality Report](docs/data_quality_report.md)
- [Data Dictionary](docs/data_dictionary.md)
- [EDA Visualization](docs/eda_visualization.html)
- [Panduan Anggota 3](docs/panduan_anggota_3.md)
- [Dokumentasi Environment Anggota 3](docs/environment_anggota_3.md)
- [Business Insights dan Rekomendasi Bisnis](docs/business_insights.md)
- [Requirements Visualization](requirements-visualization.txt)
- [Visualization Notebook](notebooks/visualization.ipynb)
- [Aggregated CSV](output/csv/)
- [Visualization Figures](output/figures/)
- [PySpark Jobs](jobs/)
- [Implementation Screenshots](docs/screenshots/)
- [MapReduce Scripts](mapreduce/)
- [Automation and Validation Scripts](scripts/)
- [MapReduce Results](mapreduce/results/)

Dokumentasi screenshot nomor 01–17 mencakup konfigurasi Docker, pengujian HDFS dan YARN, MapReduce Pi, Data Ingestion, pengujian mapper dan reducer, implementasi MapReduce, serta validasi hasil pengolahan. Nomor 18–44 mencakup setup Spark, EDA, preprocessing, feature engineering, integrasi, validasi HDFS, dan ekspor dataset. Bukti utama: [Spark Master](docs/screenshots/21_spark_master_overview.png), [validasi cleaning](docs/screenshots/34b_cleaning_validation.png), [validasi fitur](docs/screenshots/35c_feature_engineering_validation.png), [validasi join](docs/screenshots/38a_join_validation.png), [validasi akhir](docs/screenshots/43a_final_data_validation.png), [HDFS health](docs/screenshots/43b_final_hdfs_health.png), dan [ekspor](docs/screenshots/44b_export_validation.png).
Dokumentasi screenshot nomor 45–48 mencakup integrasi pekerjaan anggota 2 melalui GitHub. Nomor 49–59 mencakup pemeriksaan sumber daya, konfigurasi Kafka, pengujian producer dan consumer, persiapan event, serta Spark Structured Streaming. Nomor 60–64 mencakup konfigurasi Cassandra, pembuatan schema, integrasi Spark dan Cassandra, validasi integritas data, serta pengujian CQL.

Bukti utama implementasi streaming dan Cassandra:

- [Streaming Event Preparation](docs/screenshots/56_streaming_event_preparation.png)
- [Kafka Event Production](docs/screenshots/57_kafka_event_production.png)
- [Spark Kafka Validation](docs/screenshots/58_spark_kafka_validation.png)
- [Streaming Window Aggregation](docs/screenshots/59a_streaming_window_aggregation.png)
- [Streaming Result Validation](docs/screenshots/59b_streaming_result_validation.png)
- [Cassandra Table Schema](docs/screenshots/62_cassandra_table_schema.png)
- [Spark Cassandra Integration](docs/screenshots/63a_spark_cassandra_integration.png)
- [Cassandra Data Integrity](docs/screenshots/63b_cassandra_data_integrity.png)
- [Cassandra Query Validation](docs/screenshots/64a_cassandra_query_validation.png)
- [Cassandra Category Query](docs/screenshots/64b_cassandra_category_query.png)

Dokumentasi bukti anggota 3 mencakup verifikasi dataset gabungan, analisis Q1–Q6, validasi Parquet, ekspor dan penyalinan CSV, serta validasi notebook dan grafik. Screenshot anggota 3 dipilih untuk repository setelah pemeriksaan privasi.

## Data Limitations

- Dataset merupakan sampel riwayat pembelian pengguna Amazon di Amerika Serikat.
- Karakteristik demografis berasal dari responden survei dan tidak selalu mencerminkan individu yang melakukan setiap pembelian.
- Karakteristik demografis tidak selalu merepresentasikan kondisi responden pada setiap tahun pembelian.
- Jumlah catatan pembelian tidak dapat diinterpretasikan sebagai jumlah pesanan unik karena dataset tidak memiliki atribut Order ID.
- Data kategori produk memiliki missing value sebesar 4,83% pada dataset mentah; setelah filtering 2018–2022 terdapat 89.235 catatan (4,93%) yang ditandai `Unknown`.
- Baris identik (11.361 kelebihan baris setelah filtering) dan nilai ekstrem dipertahankan karena belum dapat dipastikan sebagai kesalahan pencatatan.
- Durasi riwayat pembelian antarresponden dapat berbeda. Jumlah catatan pembelian tidak sama dengan frekuensi pesanan unik atau frekuensi pemesanan yang dilaporkan dalam survei.
- Nilai pembelian dihitung dari harga per unit × quantity, bukan pendapatan resmi perusahaan Amazon.
- Cakupan data tahun 2023–2024 tidak diasumsikan setara dengan tahun sebelumnya; periode analisis dibatasi pada 2018–2022.
- Perbandingan antarkelompok demografis perlu mempertimbangkan perbedaan jumlah responden, khususnya kombinasi wilayah dan pendapatan dengan kelompok kecil. Jawaban `Prefer not to say` tidak boleh dianggap sebagai tingkat pendapatan tertentu.
- Batas minimum 10 responden pada penyajian segmen dan kategori tertentu merupakan aturan praktis, bukan jaminan kecukupan statistik atau anonimitas. Ranking merupakan perbandingan deskriptif pada segmen yang memenuhi syarat, bukan ukuran besarnya pasar.
- Rekomendasi bisnis merupakan usulan berdasarkan pola pada sampel dan belum diuji melalui eksperimen bisnis. KPI seperti conversion rate memerlukan data tambahan yang tidak tersedia pada dataset ini.

## Referensi

- [Open e-commerce 1.0 - Harvard Dataverse](https://doi.org/10.7910/DVN/YGLYDY)
- [Open e-commerce 1.0 - Scientific Data](https://doi.org/10.1038/s41597-024-03329-6)
- [Apache Hadoop Documentation](https://hadoop.apache.org/docs/r3.4.2/)
- [Hadoop Streaming Documentation](https://hadoop.apache.org/docs/r3.4.2/hadoop-streaming/HadoopStreaming.html)
- [Apache Spark Documentation](https://spark.apache.org/docs/)
- [Docker Documentation](https://docs.docker.com/)

## Teknologi

<picture><img alt="Docker" src="https://img.shields.io/badge/Docker-7895B2?style=flat&logo=docker&logoColor=white"></picture>
<picture><img alt="Docker Compose" src="https://img.shields.io/badge/Docker%20Compose-9785BA?style=flat&logo=docker&logoColor=white"></picture>
<picture><img alt="Apache Hadoop" src="https://img.shields.io/badge/Apache%20Hadoop-C5AD68?style=flat&logo=apachehadoop&logoColor=white"></picture>
<picture><img alt="HDFS" src="https://img.shields.io/badge/HDFS-91A982?style=flat&logo=apachehadoop&logoColor=white"></picture>
<picture><img alt="YARN" src="https://img.shields.io/badge/YARN-70A9A1?style=flat&logo=apachehadoop&logoColor=white"></picture>
<picture><img alt="MapReduce" src="https://img.shields.io/badge/MapReduce-B78DAF?style=flat&logo=apachehadoop&logoColor=white"></picture>
<picture><img alt="Apache Spark" src="https://img.shields.io/badge/Apache%20Spark-CE8275?style=flat&logo=apachespark&logoColor=white"></picture>
<picture><img alt="PySpark" src="https://img.shields.io/badge/PySpark-D5A373?style=flat&logo=apachespark&logoColor=white"></picture>
<picture><img alt="Spark SQL" src="https://img.shields.io/badge/Spark%20SQL-789BA8?style=flat&logo=apachespark&logoColor=white"></picture>
<picture><img alt="Apache Parquet" src="https://img.shields.io/badge/Apache%20Parquet-91A982?style=flat&logo=apacheparquet&logoColor=white"></picture>
<picture><img alt="Apache Kafka" src="https://img.shields.io/badge/Apache%20Kafka-8C899B?style=flat&logo=apachekafka&logoColor=white"></picture>
<picture><img alt="Spark Structured Streaming" src="https://img.shields.io/badge/Structured%20Streaming-CE8275?style=flat&logo=apachespark&logoColor=white"></picture>
<picture><img alt="Apache Cassandra" src="https://img.shields.io/badge/Apache%20Cassandra-7895B2?style=flat&logo=apachecassandra&logoColor=white"></picture>
<picture><img alt="Python" src="https://img.shields.io/badge/Python-7895B2?style=flat&logo=python&logoColor=white"></picture>
<picture><img alt="Pandas" src="https://img.shields.io/badge/Pandas-9785BA?style=flat&logo=pandas&logoColor=white"></picture>
<picture><img alt="Matplotlib" src="https://img.shields.io/badge/Matplotlib-789BA8?style=flat&logo=python&logoColor=white"></picture>
<picture><img alt="Jupyter Notebook" src="https://img.shields.io/badge/Jupyter%20Notebook-D5A373?style=flat&logo=jupyter&logoColor=white"></picture>
<picture><img alt="PowerShell" src="https://img.shields.io/badge/PowerShell-7895B2?style=flat&logo=powershell&logoColor=white"></picture>
<picture><img alt="Visual Studio Code" src="https://img.shields.io/badge/Visual%20Studio%20Code-70A9A1?style=flat&logo=visualstudiocode&logoColor=white"></picture>
<picture><img alt="GitHub" src="https://img.shields.io/badge/GitHub-8C899B?style=flat&logo=github&logoColor=white"></picture>
