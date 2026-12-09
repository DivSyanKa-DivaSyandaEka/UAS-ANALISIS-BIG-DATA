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

Hasil analisis diharapkan dapat memberikan wawasan mengenai tren pembelian, preferensi kategori produk, serta perbedaan pengeluaran konsumen berdasarkan karakteristik demografis sebagai bahan pertimbangan dalam pengembangan strategi bisnis.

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
- Periode data: 2018-2022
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

### Validasi Dataset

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

Proyek ini menggunakan arsitektur batch processing dengan komponen utama yang dijalankan dalam lingkungan Docker Compose.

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
    G --> H["Data Cleaning"]
    H --> I["Data Integration"]
    I --> J["HDFS - Clean Parquet"]
    J --> K["Spark DataFrame API"]
    J --> L["Spark SQL"]
    K --> M["HDFS - Output Parquet"]
    L --> M
    M --> N["Visualization"]
    N --> O["Business Insights"]
    T --> R["Final Report"]
    O --> R

    classDef source fill:#F4E8D5,stroke:#B89B72,color:#333
    classDef storage fill:#DCE8F5,stroke:#7895B2,color:#333
    classDef processing fill:#DFEEE4,stroke:#659A83,color:#333
    classDef spark fill:#FCE8D5,stroke:#C99A65,color:#333
    classDef output fill:#EEE5F5,stroke:#A994BA,color:#333

    class A,B source
    class C,PV,F,J,M storage
    class V,D processing
    class E,G,H,I,K,L spark
    class T,N,O,R output
```

Diagram arsitektur terperinci dapat dilihat pada [System Architecture](docs/system_architecture.md).

## Metode

Tahapan pengerjaan proyek meliputi:

1. **Data Preparation**  
   Identifikasi sumber data, validasi volume dataset, pemeriksaan struktur atribut, missing value, validasi join key, dan penyusunan kamus data.

2. **Infrastructure Setup**  
   Konfigurasi klaster Hadoop menggunakan Docker Compose, termasuk NameNode, DataNode, ResourceManager, NodeManager, dan persistent volume. Infrastruktur Apache Spark disiapkan pada tahap pengolahan lanjutan.

3. **Data Ingestion**  
   Memasukkan data pembelian dan data survei ke Hadoop Distributed File System (HDFS).

4. **MapReduce Processing**  
   Melakukan agregasi awal berupa penghitungan jumlah catatan pembelian berdasarkan kategori produk menggunakan Hadoop Streaming dan Python.

5. **Exploratory Data Analysis**  
   Mengidentifikasi karakteristik data, distribusi atribut, missing value, dan kondisi awal dataset.

6. **Data Preprocessing**  
   Menangani nilai kosong, duplikasi, tipe data, dan nilai yang tidak wajar.

7. **Data Integration**  
   Menggabungkan data pembelian dan data survei menggunakan atribut `Survey ResponseID` melalui Spark DataFrame.

8. **Data Analysis**  
   Melakukan analisis pola pembelian konsumen menggunakan Spark DataFrame API dan Spark SQL.

9. **Data Visualization and Business Insights**  
   Menyajikan hasil analisis dalam bentuk visualisasi, interpretasi, dan rekomendasi bisnis.

## Struktur Repository

```text
.
├── data/
│   └── .gitkeep
├── docs/
│   ├── screenshots/
│   ├── dataset_documentation.md
│   └── system_architecture.md
├── jobs/
├── mapreduce/
│   ├── mapper.py
│   ├── reducer.py
│   ├── summarize_results.py
│   └── results/
│       ├── category_count.tsv
│       └── top_10_categories.csv
├── notebooks/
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
└── README.md
```

### Deskripsi Folder

| Folder | Keterangan |
|---|---|
| `data/` | Penyimpanan dataset mentah secara lokal. |
| `docs/` | Dokumentasi dataset, arsitektur, dan screenshot implementasi. |
| `jobs/` | Direktori untuk pengembangan job pemrosesan data. |
| `mapreduce/` | Program mapper, reducer, dan ringkasan hasil. |
| `mapreduce/results/` | Hasil agregasi MapReduce. |
| `notebooks/` | Direktori untuk eksplorasi, analisis, dan visualisasi data. |
| `scripts/` | Script validasi dataset dan otomatisasi Hadoop. |

Dataset mentah tidak disertakan dalam repository. Dataset dapat diperoleh dari sumber resmi Harvard Dataverse.

## Installation and Setup

### 1. System Requirements

- Windows dengan PowerShell.
- Docker Desktop dengan Docker Compose.
- Git.
- Python 3 untuk validasi dataset dan pengolahan hasil lokal.
- Visual Studio Code atau code editor lainnya.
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

Untuk menghentikan layanan Hadoop:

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

### Important Notes

- Hadoop menggunakan Docker persistent volumes untuk penyimpanan metadata NameNode dan blok data DataNode.
- Jangan menjalankan `docker compose down -v` apabila ingin mempertahankan data HDFS.
- Format NameNode hanya dilakukan pada inisialisasi penyimpanan baru.
- Mapper dan reducer menggunakan Python 2.7.5 bawaan image Hadoop, sedangkan validasi dataset dan ringkasan hasil menggunakan Python 3 lokal.
- Seluruh script otomatisasi telah lolos pemeriksaan sintaks dan pengujian eksekusi pada environment Hadoop yang sudah terinisialisasi.
- Pengujian persistensi HDFS berhasil dilakukan melalui proses stop dan start container dengan hasil checksum yang identik.
- Pengujian instalasi dari volume kosong pada environment baru masih diperlukan.

## MapReduce Results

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

Tahap pengolahan menggunakan Apache Spark mencakup:

- Exploratory Data Analysis.
- Data cleaning.
- Data type transformation.
- Data integration menggunakan Survey ResponseID.
- Feature engineering.
- Penyimpanan data dalam format Parquet.
- Analisis menggunakan Spark DataFrame API dan Spark SQL.

Bagian ini akan dilengkapi berdasarkan implementasi dan hasil pengolahan Apache Spark.

## Business Insights

Analisis bisnis berfokus pada enam pertanyaan bisnis yang telah dirumuskan berdasarkan karakteristik demografis konsumen Amazon.

Hasil visualisasi, interpretasi, dan rekomendasi bisnis akan dilengkapi setelah tahap pengolahan dan analisis Apache Spark selesai.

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
| Apache Spark Setup | Pending Update |
| Exploratory Data Analysis | Pending Update |
| Data Cleaning and Integration | Pending Update |
| Spark SQL and Business Analytics | Pending Update |
| Data Visualization | Pending Update |
| Final Report and Presentation | In Progress |

## Documentation

Dokumentasi pendukung proyek tersedia pada:

- [Dataset Documentation](docs/dataset_documentation.md)
- [System Architecture](docs/system_architecture.md)
- [Implementation Screenshots](docs/screenshots/)
- [MapReduce Scripts](mapreduce/)
- [Automation and Validation Scripts](scripts/)
- [MapReduce Results](mapreduce/results/)

Dokumentasi screenshot mencakup konfigurasi Docker, pengujian HDFS dan YARN, MapReduce Pi, Data Ingestion, pengujian mapper dan reducer, implementasi MapReduce, serta validasi hasil pengolahan.

## Data Limitations

- Dataset merupakan sampel riwayat pembelian pengguna Amazon di Amerika Serikat.
- Karakteristik demografis berasal dari responden survei dan tidak selalu mencerminkan individu yang melakukan setiap pembelian.
- Karakteristik demografis tidak selalu merepresentasikan kondisi responden pada setiap tahun pembelian.
- Jumlah catatan pembelian tidak dapat diinterpretasikan sebagai jumlah pesanan unik karena dataset tidak memiliki atribut Order ID.
- Data kategori produk memiliki missing value sebesar 4,83%.
- Perbandingan antarkelompok demografis perlu mempertimbangkan perbedaan jumlah responden.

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
<picture><img alt="Python" src="https://img.shields.io/badge/Python-7895B2?style=flat&logo=python&logoColor=white"></picture>
<picture><img alt="Pandas" src="https://img.shields.io/badge/Pandas-9785BA?style=flat&logo=pandas&logoColor=white"></picture>
<picture><img alt="Matplotlib" src="https://img.shields.io/badge/Matplotlib-789BA8?style=flat&logo=python&logoColor=white"></picture>
<picture><img alt="Jupyter Notebook" src="https://img.shields.io/badge/Jupyter%20Notebook-D5A373?style=flat&logo=jupyter&logoColor=white"></picture>
<picture><img alt="PowerShell" src="https://img.shields.io/badge/PowerShell-7895B2?style=flat&logo=powershell&logoColor=white"></picture>
<picture><img alt="Visual Studio Code" src="https://img.shields.io/badge/Visual%20Studio%20Code-70A9A1?style=flat&logo=visualstudiocode&logoColor=white"></picture>
<picture><img alt="GitHub" src="https://img.shields.io/badge/GitHub-8C899B?style=flat&logo=github&logoColor=white"></picture>
