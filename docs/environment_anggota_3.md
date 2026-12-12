# Dokumentasi Environment Anggota 3

## 1. Gambaran Umum

Pengerjaan bagian analisis dan visualisasi menggunakan dua environment, yaitu Docker Environment dan Local Python Environment.

Docker Environment digunakan untuk penyimpanan data di HDFS, validasi dataset gabungan, pemrosesan data menggunakan Apache Spark, penyimpanan hasil dalam format Parquet, dan ekspor hasil agregasi ke CSV.

Local Python Environment digunakan untuk membaca hasil agregasi, membuat visualisasi, dan memeriksa hasil visualisasi melalui Jupyter Notebook di Visual Studio Code.

Pemisahan environment dilakukan agar pemrosesan data berukuran besar tetap menggunakan Spark, sedangkan visualisasi dapat dilakukan menggunakan hasil agregasi berukuran kecil pada Python lokal.

## 2. Spesifikasi Perangkat

Perangkat yang digunakan selama pengerjaan memiliki spesifikasi sebagai berikut.

| Komponen | Spesifikasi |
|---|---|
| Sistem operasi | Windows |
| Prosesor | Intel Core i7-11800H |
| Logical processor | 16 |
| RAM | 8 GB |
| Penyimpanan | SSD NVMe |
| Virtualisasi | Aktif |
| Backend Docker | WSL 2 |
| Distribusi WSL | Ubuntu 24.04 |
| Code editor | Visual Studio Code |
| Terminal | PowerShell |

Dengan kapasitas RAM sebesar 8 GB, penggunaan resource Docker disesuaikan agar proses analisis dapat berjalan tanpa membebani sistem operasi secara berlebihan.

## 3. Versi Software Utama

| Software | Versi |
|---|---|
| Docker | 29.10.1 |
| Docker Compose | v5.8.1 |
| Git | 2.50.1.windows.1 |
| WSL | 3.0.5.0 |
| WSL Kernel | 6.18.58.1-1 |
| Python lokal | 3.10.11 |
| pip | 26.1.1 |

Versi software diperiksa secara langsung melalui terminal pada tanggal 12 Desember 2026.

## 4. Docker Environment

### 4.1 Docker Image

Docker image yang digunakan dalam pemrosesan data anggota 3 adalah sebagai berikut.

| Docker image | Tag | Platform |
|---|---|---|
| apache/hadoop | 3.4.2 | linux/amd64 |
| spark | 3.5.9-python3 | linux/amd64 |

NameNode dan DataNode menggunakan image Hadoop yang sama, sedangkan Spark Master dan Spark Worker menggunakan image Spark yang sama.

### 4.2 Service yang Digunakan

| Service | Fungsi | Port yang Dipublikasikan |
|---|---|---|
| namenode | Mengelola metadata dan namespace HDFS | 9870 |
| datanode | Menyimpan blok data HDFS | - |
| spark-master | Mengelola resource dan aplikasi Spark Standalone | 7077, 8080 |
| spark-worker | Menjalankan task pemrosesan Spark | 8081 |

Keempat service tersebut digunakan selama pengerjaan analisis batch anggota 3.

ResourceManager dan NodeManager tidak dijalankan selama tahap analisis anggota 3 karena pemrosesan menggunakan Spark Standalone. Kafka dan Cassandra juga tidak dijalankan pada tahap ini.

YARN dan MapReduce tetap menjadi bagian dari jalur wajib proyek kelompok, sedangkan Kafka dan Cassandra merupakan bagian pengembangan lanjutan yang dikerjakan oleh anggota kelompok lainnya.

### 4.3 Versi Runtime

| Software | Versi |
|---|---|
| Apache Hadoop | 3.4.2 |
| Apache Spark | 3.5.9 |
| PySpark | 3.5.9 |
| Python dalam container Spark | 3.10.12 |
| Java OpenJDK dalam container Spark | 11.0.33 |
| Scala | 2.12.18 |
| Py4J | 0.10.9.7 |

Versi Apache Spark diperiksa menggunakan spark-submit, sedangkan versi PySpark dikonfirmasi melalui library Python yang tersedia dalam distribusi Spark.

### 4.4 Alokasi Resource WSL

Konfigurasi WSL 2 yang digunakan selama pengerjaan adalah sebagai berikut.

| Resource | Alokasi |
|---|---|
| Memory | 4 GB |
| Processor | 4 |
| Swap | 4 GB |

Alokasi tersebut digunakan untuk membatasi penggunaan resource WSL 2 sehingga sistem operasi masih memiliki resource yang cukup untuk menjalankan Visual Studio Code, terminal, dan aplikasi lainnya.

Konfigurasi ini merupakan penyesuaian terhadap perangkat yang digunakan dan dapat disesuaikan kembali pada perangkat dengan kapasitas RAM yang lebih besar.

### 4.5 Konfigurasi Spark

| Parameter | Nilai |
|---|---|
| Cluster manager | Spark Standalone |
| Master URL | spark://spark-master:7077 |
| Deploy mode | client |
| Spark Worker Cores | 2 |
| Spark Worker Memory | 1 GB |
| Driver Memory | 512 MB |
| Executor Memory | 768 MB |
| Executor Cores | 2 |
| Total Executor Cores | 2 |
| Spark SQL Shuffle Partitions | 8 |
| HDFS Replication Factor | 1 |
| Hadoop User | hadoop |

Konfigurasi tersebut digunakan selama proses validasi dataset, analisis enam pertanyaan bisnis, validasi hasil analisis, dan ekspor CSV.

Penggunaan replication factor sebesar 1 disesuaikan dengan konfigurasi HDFS yang hanya memiliki satu DataNode.

### 4.6 Alamat Akses dan Penyimpanan HDFS

| Keterangan | Alamat |
|---|---|
| HDFS NameNode Web UI | http://localhost:9870 |
| Spark Master Web UI | http://localhost:8080 |
| Spark Worker Web UI | http://localhost:8081 |
| HDFS RPC | hdfs://namenode:8020 |
| Dataset gabungan | /user/hadoop/clean/data_gabungan |
| Hasil analisis Parquet | /user/hadoop/output/analysis |
| Hasil ekspor CSV | /user/hadoop/output/visualization |

Alamat localhost digunakan untuk mengakses dashboard dari perangkat yang menjalankan Docker.

Alamat namenode dan spark-master digunakan untuk komunikasi antarservice di dalam jaringan Docker Compose.

## 5. Local Python Environment

### 5.1 Versi Python

Python yang digunakan untuk visualisasi lokal adalah Python versi 3.10.11.

Python lokal memiliki versi yang berbeda dengan Python dalam container Spark karena keduanya merupakan environment yang terpisah.

### 5.2 Library yang Digunakan

| Library | Versi | Fungsi |
|---|---|---|
| Pandas | 2.2.3 | Membaca dan mengolah hasil agregasi CSV |
| NumPy | 2.2.6 | Mendukung operasi numerik |
| Matplotlib | 3.10.3 | Membuat dan menyimpan grafik |
| Seaborn | 0.13.2 | Membuat visualisasi statistik dan heatmap |
| Jupyter Core | 5.7.2 | Mendukung environment Jupyter |
| IPyKernel | 6.29.5 | Menjalankan kode Python pada notebook |
| NBFormat | 5.11.1 | Memvalidasi struktur notebook |
| Pillow | 11.2.1 | Memvalidasi file gambar PNG |

Daftar library beserta versinya tersedia pada file [requirements-visualization.txt](../requirements-visualization.txt).

Library tersebut dapat dipasang pada Python environment yang sesuai menggunakan perintah berikut.

```powershell
python -m pip install -r requirements-visualization.txt
```

Visualisasi dijalankan melalui Visual Studio Code dengan ekstensi Jupyter dan kernel Python yang telah disiapkan.

PySpark tidak perlu dipasang pada Python lokal karena seluruh pemrosesan Spark dilakukan melalui container Docker.

### 5.3 Validasi Library

Versi library yang terpasang telah dibandingkan dengan versi yang tercantum pada file requirements-visualization.txt.

| Pemeriksaan | Hasil |
|---|---:|
| Jumlah library | 8 |
| Versi sesuai | 8 |
| Versi tidak sesuai | 0 |
| Exit code | 0 |
| Status validasi | PASS |

Validasi tersebut menunjukkan bahwa versi library yang didokumentasikan sesuai dengan environment yang digunakan selama pengerjaan.

Validasi instalasi ulang pada perangkat atau environment baru belum dilakukan.

## 6. Alur Penggunaan Environment

| Tahapan | Environment | Hasil |
|---|---|---|
| Validasi dataset gabungan | Docker dan Spark | Dataset tervalidasi |
| Analisis Q1–Q6 | Docker dan Spark | Hasil agregasi |
| Penyimpanan hasil analisis | Docker dan HDFS | 14 tabel Parquet |
| Validasi hasil analisis | Docker dan Spark | Hasil analisis tervalidasi |
| Ekspor hasil agregasi | Docker dan Spark | 14 CSV di HDFS |
| Penyalinan CSV | HDFS dan perangkat lokal | 14 CSV lokal |
| Visualisasi | Python lokal dan Jupyter | 16 grafik PNG |
| Interpretasi hasil | Visual Studio Code | Dokumentasi business insights |

Dataset gabungan memiliki 1.810.793 catatan pembelian, sedangkan hasil agregasi yang digunakan dalam visualisasi hanya terdiri dari 379 baris yang tersebar pada 14 file CSV.

Pemrosesan dataset gabungan dilakukan menggunakan Spark. Python lokal hanya digunakan untuk mengolah hasil agregasi yang berukuran kecil dan membuat visualisasi.

## 7. Kendala dan Solusi

### 7.1 Keterbatasan Kapasitas RAM

Kapasitas RAM perangkat sebesar 8 GB membatasi jumlah service Docker yang dapat dijalankan secara bersamaan.

Solusi yang digunakan adalah membatasi resource WSL 2, menyesuaikan alokasi memory Spark, dan hanya menjalankan service yang diperlukan selama analisis batch.

### 7.2 Pengelolaan Ruang Penyimpanan

Docker image, virtual disk WSL, dataset, dan hasil pemrosesan membutuhkan ruang penyimpanan yang cukup besar.

Untuk mengurangi penggunaan ruang pada drive sistem, lokasi penyimpanan Docker dan file proyek ditempatkan pada drive D.

### 7.3 Permission pada Volume HDFS

Pada saat konfigurasi awal, terdapat kendala hak akses pada direktori penyimpanan NameNode dan DataNode.

Kendala tersebut ditangani dengan menyesuaikan kepemilikan direktori volume kepada pengguna hadoop sebelum melakukan inisialisasi HDFS.

Inisialisasi NameNode hanya dilakukan pada saat menyiapkan volume HDFS baru. Format ulang tidak dilakukan terhadap volume yang sudah berisi data.

### 7.4 Pemeriksaan Versi PySpark

Saat memeriksa versi PySpark menggunakan Python secara langsung di dalam container Spark, muncul pesan ModuleNotFoundError.

Hal tersebut terjadi karena lokasi library PySpark bawaan Spark belum termasuk dalam Python search path pada proses Python tersebut.

Pemeriksaan dilakukan kembali dengan menambahkan lokasi library bawaan Spark ke search path sementara. Hasil pemeriksaan menunjukkan bahwa PySpark versi 3.5.9 tersedia dan dapat diimpor.

Seluruh job analisis sebelumnya dijalankan menggunakan spark-submit, sehingga tidak diperlukan instalasi PySpark tambahan.

### 7.5 Validasi Notebook Visualisasi

Pada saat melakukan pemeriksaan struktur notebook, library nbformat belum tersedia pada Python lokal.

Kendala tersebut ditangani dengan memasang nbformat versi 5.11.1. Setelah itu, pemeriksaan struktur notebook berhasil dilakukan.

## 8. Catatan Reproducibility

Konfigurasi environment yang didokumentasikan merupakan konfigurasi yang berhasil digunakan selama pengerjaan bagian anggota 3.

Untuk menjalankan ulang proyek, beberapa hal yang perlu diperhatikan adalah:

- Menggunakan Docker image Hadoop dan Spark sesuai konfigurasi repository.
- Menyesuaikan alokasi resource dengan kapasitas perangkat.
- Memastikan dataset gabungan tersedia dan dapat dibaca dari HDFS.
- Menjalankan script PySpark melalui spark-submit.
- Menggunakan file requirements-visualization.txt untuk menyiapkan environment visualisasi.
- Memilih kernel Python yang sesuai saat menjalankan notebook.
- Tidak melakukan format ulang NameNode atau menghapus volume HDFS yang masih berisi data.

Dokumentasi ini berfokus pada environment analisis batch dan visualisasi anggota 3. Konfigurasi serta panduan penggunaan komponen lain mengikuti dokumentasi proyek kelompok.

## 9. Kesimpulan

Penggunaan Docker Environment dan Local Python Environment memungkinkan proses pengolahan data dan visualisasi dilakukan sesuai kebutuhan masing-masing tahapan.

Apache Spark dan Hadoop HDFS digunakan untuk pemrosesan dan penyimpanan data berukuran besar, sedangkan Python lokal digunakan untuk visualisasi hasil agregasi.

Penyesuaian konfigurasi resource memungkinkan seluruh proses analisis anggota 3 diselesaikan pada perangkat dengan RAM 8 GB.
