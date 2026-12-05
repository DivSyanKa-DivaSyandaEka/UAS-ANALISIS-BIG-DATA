# Analisis Pola Pembelian Konsumen Amazon Berdasarkan Karakteristik Demografis Menggunakan Hadoop dan Apache Spark

Proyek Ujian Akhir Semester (UAS) Analisis Big Data  
S1 Sains Data – Kelompok 7 / 2023D  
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

Dataset yang digunakan adalah **Open e-commerce 1.0**, yang diperoleh dari repositori Harvard Dataverse.

- Sumber: [Harvard Dataverse](https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/YGLYDY)
- DOI: [10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY)
- Lisensi: CC0 1.0
- Periode data: 2018–2022

Dataset terdiri dari riwayat pembelian Amazon dan hasil survei yang mencakup karakteristik demografis serta perilaku konsumen.

| Karakteristik | Jumlah |
|---|---:|
| Catatan pembelian | 1.850.717 |
| Responden survei | 5.027 |
| Atribut data pembelian | 8 |
| Atribut data survei | 23 |
| Periode pembelian | 2018–2022 |
| Format data | CSV |

File utama yang digunakan:

- `amazon-purchases.csv` — Data riwayat pembelian konsumen Amazon.
- `survey.csv` — Data survei dan karakteristik demografis konsumen.
- `fields.csv` — Dokumentasi dan deskripsi atribut pada data survei.

Kedua dataset utama diintegrasikan menggunakan atribut `Survey ResponseID` dengan relasi many-to-one, yaitu satu responden dapat memiliki banyak catatan pembelian.

## Pertanyaan Bisnis

1. Bagaimana perbedaan preferensi kategori produk berdasarkan kelompok usia konsumen Amazon?
2. Bagaimana perbedaan tingkat pendapatan rumah tangga berkaitan dengan pengeluaran dan frekuensi pembelian konsumen Amazon?
3. Bagaimana perbedaan pola pembelian dan preferensi kategori produk berdasarkan jenis kelamin konsumen Amazon?
4. Bagaimana perubahan tren pembelian konsumen Amazon selama periode 2018–2022 berdasarkan kelompok usia dan tingkat pendapatan?
5. Segmen konsumen berdasarkan usia dan tingkat pendapatan manakah yang memiliki nilai pembelian dan frekuensi pembelian tertinggi?
6. Bagaimana perbedaan preferensi kategori produk dan rata-rata pengeluaran konsumen berdasarkan wilayah tempat tinggal dan tingkat pendapatan?

## Arsitektur Sistem

Proyek ini menggunakan arsitektur batch processing dengan seluruh komponen utama dijalankan dalam lingkungan Docker Compose.

| Komponen | Fungsi |
|---|---|
| Docker Compose | Mengelola dan menjalankan layanan dalam container. |
| Hadoop HDFS | Menyimpan data mentah, data bersih, dan hasil analisis secara terdistribusi. |
| Hadoop YARN | Mengelola sumber daya dan eksekusi job MapReduce. |
| MapReduce | Melakukan pemrosesan dan agregasi awal pada dataset. |
| Apache Spark | Melakukan eksplorasi, pembersihan, integrasi, dan analisis data. |
| Apache Parquet | Menyimpan hasil pemrosesan data dalam format kolumnar. |
| Python | Mengembangkan skrip pemrosesan dan visualisasi data. |

Alur pemrosesan data:

```mermaid
flowchart TD
    A[Amazon Purchases CSV] --> C[Hadoop HDFS - Raw Data]
    B[Survey CSV] --> C
    C --> D[Hadoop MapReduce]
    C --> E[Apache Spark]
    D --> F[MapReduce Output]
    E --> G[Exploratory Data Analysis]
    G --> H[Data Cleaning]
    H --> I[Data Integration]
    I --> J[HDFS - Clean Parquet]
    J --> K[Spark DataFrame API]
    J --> L[Spark SQL]
    K --> M[HDFS - Output Parquet]
    L --> M
    M --> N[Visualization]
    N --> O[Business Insights]
```

## Metode

Tahapan pengerjaan proyek meliputi:

1. **Data Preparation**  
   Identifikasi sumber data, validasi volume dataset, pemeriksaan struktur atribut, dan penyusunan kamus data.

2. **Infrastructure Setup**  
   Konfigurasi klaster Hadoop dan Apache Spark menggunakan Docker Compose.

3. **Data Ingestion**  
   Memasukkan data pembelian dan data survei ke Hadoop Distributed File System (HDFS).

4. **MapReduce Processing**  
   Melakukan agregasi awal berupa penghitungan jumlah catatan pembelian berdasarkan kategori produk.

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

## Referensi

- [Open e-commerce 1.0 – Harvard Dataverse](https://doi.org/10.7910/DVN/YGLYDY)
- [Open e-commerce 1.0 – Scientific Data](https://doi.org/10.1038/s41597-024-03329-6)
- [Apache Hadoop Documentation](https://hadoop.apache.org/docs/r3.4.2/)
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
<picture><img alt="Visual Studio Code" src="https://img.shields.io/badge/Visual%20Studio%20Code-70A9A1?style=flat&logo=visualstudiocode&logoColor=white"></picture>
<picture><img alt="GitHub" src="https://img.shields.io/badge/GitHub-8C899B?style=flat&logo=github&logoColor=white"></picture>

