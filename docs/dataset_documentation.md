# Dataset Documentation

## 1. Dataset Overview

Dataset yang digunakan dalam project ini adalah **Open e-commerce 1.0: Five years of crowdsourced U.S. Amazon purchase histories with user demographics**.

Dataset berisi riwayat pembelian pengguna Amazon di Amerika Serikat selama periode 2018–2022 yang dilengkapi dengan informasi demografis responden.

### Dataset Information

| Information | Description |
|---|---|
| Dataset Name | Open e-commerce 1.0 |
| Repository | Harvard Dataverse |
| Authors | Alex Berke, Dan Calacci, Robert Mahari, Takahiro Yabe, Kent Larson, Sandy Pentland |
| Publication Year | 2023 |
| Data Period | 2018–2022 |
| Geographic Coverage | United States |
| File Format | CSV |
| License | [Creative Commons CC0 1.0 Universal](https://creativecommons.org/publicdomain/zero/1.0/) |
| Download Date | 5 December 2026 |
| Dataset DOI | https://doi.org/10.7910/DVN/YGLYDY |
| Research Paper DOI | https://doi.org/10.1038/s41597-024-03329-6 |

## 2. Dataset Specifications

| Filename | Records | Columns | Size |
|---|---:|---:|---:|
| amazon-purchases.csv | 1,850,717 | 8 | 313.07 MB |
| survey.csv | 5,027 | 23 | 1.34 MB |
| fields.csv | 23 | 2 | 2.53 KB |

Total ukuran keseluruhan file adalah sekitar 314.42 MB.

Dataset amazon-purchases.csv dan survey.csv digunakan sebagai sumber utama pengolahan data, sedangkan fields.csv digunakan sebagai referensi dokumentasi atribut survei.

## 3. Dataset Requirements

| Requirement | Dataset Specification | Status |
|---|---|---|
| Minimum 1 million records or 500 MB | 1,850,717 purchase records | Passed |
| Minimum 5 columns | 8 purchase attributes | Passed |
| Temporal or categorical attribute | Order Date and Category | Passed |
| Supported file format | CSV | Passed |
| Recommended maximum size of 5 GB | Approximately 314.42 MB | Passed |
| Real-world dataset | Amazon purchase history | Passed |

## 4. Data Dictionary

### 4.1 Amazon Purchases Dataset

| Attribute | Recommended Data Type | Description |
|---|---|---|
| Order Date | Date | Tanggal pembelian produk |
| Purchase Price Per Unit | Decimal | Harga pembelian per unit produk |
| Quantity | Numeric | Jumlah unit produk yang dibeli |
| Shipping Address State | String | Wilayah tujuan pengiriman |
| Title | String | Nama atau judul produk |
| ASIN/ISBN (Product Code) | String | Kode identifikasi produk |
| Category | String | Kategori produk |
| Survey ResponseID | String | ID penghubung dengan dataset survei |

### 4.2 Survey Dataset

| Attribute | Description | Analysis Usage |
|---|---|---|
| Survey ResponseID | ID responden survei | Join Key |
| Q-demos-age | Kelompok usia responden | Selected |
| Q-demos-hispanic | Latar belakang Hispanik atau Latino | Not Selected |
| Q-demos-race | Ras yang diidentifikasi responden | Not Selected |
| Q-demos-education | Tingkat pendidikan terakhir | Not Selected |
| Q-demos-income | Pendapatan rumah tangga sebelum pajak selama 12 bulan terakhir | Selected |
| Q-demos-gender | Identitas gender responden | Selected |
| Q-sexual-orientation | Orientasi seksual responden | Not Selected |
| Q-demos-state | Wilayah tempat tinggal responden | Selected |
| Q-amazon-use-howmany | Jumlah orang yang berbagi akun Amazon | Not Selected |
| Q-amazon-use-hh-size | Jumlah anggota rumah tangga | Not Selected |
| Q-amazon-use-how-oft | Frekuensi pemesanan Amazon oleh responden dan pengguna akun bersama | Selected |
| Q-substance-use-cigarettes | Informasi kebiasaan merokok | Not Selected |
| Q-substance-use-marijuana | Informasi penggunaan marijuana | Not Selected |
| Q-substance-use-alcohol | Informasi konsumsi alkohol | Not Selected |
| Q-personal-diabetes | Informasi kondisi diabetes | Not Selected |
| Q-personal-wheelchair | Informasi penggunaan kursi roda | Not Selected |
| Q-life-changes | Perubahan kehidupan selama tahun 2021 | Not Selected |
| Q-sell-YOUR-data | Pendapat mengenai penjualan data pembelian pribadi | Not Selected |
| Q-sell-consumer-data | Pendapat mengenai penjualan data konsumen | Not Selected |
| Q-small-biz-use | Pendapat mengenai akses data bagi bisnis kecil | Not Selected |
| Q-census-use | Pendapat mengenai penggunaan data pembelian untuk sensus | Not Selected |
| Q-research-society | Pendapat mengenai penggunaan data untuk penelitian sosial | Not Selected |

Deskripsi atribut survei mengacu pada dokumentasi fields.csv yang disediakan bersama dataset asli.

## 5. Dataset Validation

Validasi dataset dilakukan menggunakan script Python:

`python scripts/validate_dataset.py`

### 5.1 Structural Validation

| Dataset | Total Records | Valid Rows | Invalid Rows |
|---|---:|---:|---:|
| Amazon Purchases | 1,850,717 | 1,850,717 | 0 |
| Survey | 5,027 | 5,027 | 0 |
| Fields | 23 | 23 | 0 |

Seluruh record memiliki jumlah kolom yang sesuai dengan struktur masing-masing file CSV. Validasi ini merupakan pemeriksaan struktur data, bukan pemeriksaan seluruh konsistensi nilai.

### 5.2 Missing Values — Amazon Purchases

| Attribute | Missing Records | Percentage |
|---|---:|---:|
| Order Date | 0 | 0.00% |
| Purchase Price Per Unit | 0 | 0.00% |
| Quantity | 0 | 0.00% |
| Shipping Address State | 87,812 | 4.74% |
| Title | 89,740 | 4.85% |
| ASIN/ISBN (Product Code) | 973 | 0.05% |
| Category | 89,458 | 4.83% |
| Survey ResponseID | 0 | 0.00% |

### 5.3 Missing Values — Survey

Kolom Q-life-changes memiliki 3,384 nilai kosong atau 67.32% dari keseluruhan record survei.

Seluruh atribut lainnya, termasuk atribut demografis yang dipilih untuk analisis, tidak memiliki nilai kosong berdasarkan pemeriksaan awal.

Missing value pada tahap ini didefinisikan sebagai nilai kosong atau hanya berisi whitespace. Pemeriksaan terhadap kode khusus yang merepresentasikan nilai tidak tersedia dilakukan pada tahap data cleaning.

## 6. Join Key Validation

Kedua dataset dihubungkan menggunakan atribut Survey ResponseID.

Validasi dilakukan menggunakan script:

`python scripts/validate_join_key.py`

### Validation Results

| Indicator | Result |
|---|---:|
| Purchase Records | 1,850,717 |
| Survey Records | 5,027 |
| Unique Purchase IDs | 5,027 |
| Unique Survey IDs | 5,027 |
| Duplicate Survey IDs | 0 |
| Matched IDs | 5,027 |
| Unmatched Purchase IDs | 0 |
| Unmatched Survey IDs | 0 |
| Matched Records | 1,850,717 |
| Unmatched Records | 0 |
| Match Rate | 100.00% |
| Expected Left Join Rows | 1,850,717 |

**Validation Status: PASSED**

Hubungan antara dataset Amazon Purchases dan Survey adalah many-to-one. Setiap responden dapat memiliki banyak catatan pembelian, sedangkan setiap Survey ResponseID pada dataset Survey bersifat unik.

Penggabungan dataset direncanakan menggunakan left join melalui Apache Spark agar seluruh catatan pembelian tetap dipertahankan.

## 7. Data Storage in HDFS

Dataset mentah disimpan pada direktori berikut:

    /user/hadoop/raw/
    ├── amazon-purchases.csv
    └── survey.csv

File fields.csv tidak dimasukkan ke HDFS karena hanya digunakan sebagai dokumentasi atribut survei.

HDFS menggunakan Docker persistent volumes untuk menyimpan metadata NameNode dan blok data DataNode.

## 8. Initial MapReduce Results

Pengolahan awal dilakukan menggunakan Hadoop Streaming dengan mapper dan reducer berbasis Python.

| Indicator | Result |
|---|---:|
| Total Input Records Excluding Header | 1,850,717 |
| Valid Records | 1,850,717 |
| Missing Category | 89,458 |
| Missing Category Percentage | 4.83% |
| Output Category Groups | 1,872 |
| Total Aggregated Records | 1,850,717 |
| Record Count Difference | 0 |

Kategori kosong dikelompokkan sebagai Unknown agar seluruh catatan pembelian tetap diperhitungkan.

### Output Files

- mapreduce/results/category_count.tsv
- mapreduce/results/top_10_categories.csv

## 9. Data Processing Recommendations

Tahap pengolahan data menggunakan Apache Spark mencakup:

- Pemeriksaan dan penyesuaian tipe data.
- Penanganan missing values sesuai kebutuhan analisis.
- Pemeriksaan duplikasi record.
- Pemeriksaan anomali harga dan jumlah unit.
- Pemilihan atribut demografis yang relevan.
- Penggabungan dataset menggunakan Survey ResponseID.
- Ekstraksi tahun dan bulan dari Order Date.
- Pembentukan atribut nilai pembelian.
- Penyimpanan hasil pengolahan dalam format Parquet di HDFS.

Nilai pembelian dapat dihitung menggunakan:

Purchase Value = Purchase Price Per Unit × Quantity

## 10. Data Limitations

- Dataset merepresentasikan sampel pengguna Amazon di Amerika Serikat, bukan seluruh populasi pengguna Amazon.
- Karakteristik demografis berasal dari responden survei dan tidak selalu merepresentasikan individu yang melakukan setiap pembelian.
- Karakteristik demografis tidak harus mencerminkan kondisi responden pada setiap tahun pembelian.
- Shipping Address State berbeda dengan Q-demos-state karena wilayah pengiriman tidak selalu sama dengan wilayah tempat tinggal.
- Dataset tidak memiliki atribut Order ID sehingga jumlah record pembelian tidak dapat diinterpretasikan sebagai jumlah pesanan unik.
- Kategori produk memiliki nilai kosong yang perlu ditangani sesuai kebutuhan analisis.
- Jumlah record pembelian antarkelompok demografis perlu mempertimbangkan perbedaan jumlah responden.
- Atribut sensitif yang tidak relevan dengan pertanyaan bisnis tidak digunakan dalam analisis.

## 11. Data Privacy and Repository Management

Dataset mentah tidak diunggah ke repository GitHub. Pengguna dapat memperoleh dataset dari sumber resmi Harvard Dataverse dan menyimpannya dalam folder data/ secara lokal.

Repository menyimpan kode program, konfigurasi, dokumentasi, dan hasil agregasi yang tidak menampilkan identitas responden.

## 12. References

1. Berke, A., Calacci, D., Mahari, R., Yabe, T., Larson, K., & Pentland, S. (2023). Open e-commerce 1.0: Five years of crowdsourced U.S. Amazon purchase histories with user demographics. Harvard Dataverse. https://doi.org/10.7910/DVN/YGLYDY

2. Berke, A., Calacci, D., Mahari, R., Yabe, T., Larson, K., & Pentland, S. (2024). Open e-commerce 1.0, five years of crowdsourced U.S. Amazon purchase histories with user demographics. Scientific Data, 11. https://doi.org/10.1038/s41597-024-03329-6
