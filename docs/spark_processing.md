# Dokumentasi Spark Processing — Anggota 2

## 1. Tujuan dan ruang lingkup

Mengolah riwayat pembelian Amazon dan data survei demografi menjadi dataset terintegrasi untuk enam pertanyaan bisnis. Sumber: Open e-commerce 1.0, Harvard Dataverse ([DOI 10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY)). Periode analisis dibatasi 2018–2022. Satu baris mewakili satu catatan pembelian, bukan satu pesanan unik. Tahap ini melanjutkan ingest HDFS dan MapReduce anggota 1; analisis bisnis dilakukan oleh anggota 3.

## 2. Environment dan arsitektur

- Hadoop 3.4.2 (image `apache/hadoop:3.4.2`), HDFS dengan satu NameNode, satu DataNode, replication factor 1.
- Spark standalone 3.5.9 (image `spark:3.5.9-python3`), satu master dan satu worker. Worker: 2 core dan 1 GiB memory. Java 11 pada Spark.
- Windows, Docker Desktop dengan WSL2; konfigurasi pengujian laptop anggota 2: alokasi WSL 4 GB RAM dan 4 logical CPU, swap 4 GB. Driver 512 MiB, executor 768 MiB, 2 core, shuffle partitions 8.
- Service Spark ditambahkan ke `docker-compose.yml` tanpa menghapus service Hadoop/YARN sebelumnya. `./jobs:/opt/jobs` dipasang pada master dan worker. Spark Master UI: http://localhost:8080; Worker UI: http://localhost:8081; NameNode UI: http://localhost:9870.
- YARN ResourceManager dan NodeManager dapat dihentikan sementara jika hanya menjalankan Spark standalone untuk menghemat RAM; aktifkan kembali jika akan menjalankan MapReduce. Tidak menjalankan `docker compose down -v` karena volume data HDFS dapat terhapus.

Bukti: [image Spark](screenshots/18_spark_docker_image.png), [Compose](screenshots/19_spark_docker_compose.png), [container](screenshots/20_spark_containers.png), [Master](screenshots/21_spark_master_overview.png), [Worker](screenshots/22_spark_worker_overview.png), [uji koneksi](screenshots/23a_spark_hdfs_connection.png), [uji Parquet](screenshots/23b_spark_hdfs_parquet_output.png).

## 3. Alur pengolahan

```mermaid
flowchart TD
    A[CSV pembelian di HDFS] --> C[EDA]
    B[CSV survei di HDFS] --> C
    C --> D[Filtering 2018–2022 dan cleaning pembelian]
    C --> E[Seleksi dan cleaning atribut survei]
    D --> F[Feature engineering]
    F --> G[Parquet purchases]
    E --> H[Parquet survey]
    G --> I[Left Join + Broadcast]
    H --> I
    I --> J[Validasi dan Parquet data_gabungan]
    J --> K[Business analytics anggota 3]
```

| Program | Fungsi | Hasil |
|---|---|---|
| `00_test_spark_hdfs.py` | Menguji akses Spark ke HDFS | Berhasil membaca CSV dan menulis/membaca lima baris Parquet uji |
| `01_exploration.py` | EDA dan validasi data mentah | Dimensi, missing values, duplikat, statistik, distribusi dan kecocokan ID |
| `01b_eda_visualization.py` | Visualisasi hasil agregasi | `docs/eda_visualization.html`, lima grafik |
| `02_preprocessing.py` | Filtering, cleaning, feature engineering | Parquet `clean/purchases` dan `clean/survey` |
| `03_join_data.py` | Integrasi dan validasi akhir | Parquet `clean/data_gabungan` |

### 3.1 EDA

CSV dibaca dengan `header=True`, `inferSchema=False`, `quote='"'`, `escape='"'` untuk mengikuti format tanda kutip pada sumber. Tipe awal adalah string; konversi tipe dilakukan setelah memeriksa nilai. Missing value mencakup null, teks kosong/whitespace, dan literal NULL. Konfigurasi pembacaan diperbaiki setelah pemeriksaan menunjukkan masalah parsing pada judul produk yang mengandung tanda kutip. Data mentah tidak diubah.

Hasil EDA: 1.850.717 catatan pembelian × 8 atribut dan 5.027 responden × 23 atribut; seluruh 5.027 ID pembelian memiliki pasangan survei. Tanggal valid 2018-01-01–2024-08-15; harga dan quantity positif, quantity bulat; harga memiliki maksimal dua digit desimal signifikan. Ditemukan 11.624 kelebihan baris identik. Distribusi data tahun 2023–2024 jauh lebih sedikit daripada 2018–2022; kelengkapan cakupan antarperiode belum terbukti setara.

Lima grafik EDA menampilkan distribusi tahun, 10 kategori diketahui teratas, usia, pendapatan, dan pendidikan. EDA ini menggambarkan data mentah, bukan data yang sudah dibatasi periode. Lihat [visualisasi](eda_visualization.html) dan [laporan kualitas](data_quality_report.md).

Bukti: screenshot 24–31 (lihat folder [screenshots](screenshots/)).

### 3.2 Filtering dan cleaning

Filtering menggunakan tanggal 2018-01-01 sampai 2022-12-31 (inklusif) untuk konsistensi enam pertanyaan bisnis. Sebanyak 39.924 catatan dikecualikan (39.923 pada 2023, satu pada 2024); 1.810.793 catatan (97,84%) dipertahankan. Ini seleksi ruang lingkup, bukan indikasi tanggal rusak.

| Keputusan | Alasan |
|---|---|
| `category` dan `shipping_state` kosong ditandai `Unknown` | Nilai dan waktu pembelian tetap valid; penanda eksplisit tanpa mengarang kategori atau alamat. |
| `product_title` dan `product_code` kosong tetap null | Tidak mengarang deskripsi atau identitas produk; jangan memasukkan null sebagai produk unik. |
| Tidak melakukan `dropna()` terhadap seluruh tabel | Missing pada satu kolom tidak membatalkan nilai pembelian, quantity, tanggal atau ID. |
| Tidak mengimputasi modus, mean, median | Missing terdapat pada atribut kategorikal/identitas; modus dapat membiaskan distribusi kategori. Harga dan quantity tidak kosong. |
| Baris identik dipertahankan | Tidak tersedia Order ID untuk membedakan pembelian yang sah dengan kesalahan duplikasi; terdapat 11.361 kelebihan baris identik sebelum cleaning dalam periode terpilih. |
| Nilai ekstrem dipertahankan | Belum terbukti salah; produk mahal atau pembelian banyak unit mungkin sah. Median dan analisis sensitivitas dapat digunakan sebagai pembanding. |
| Tanggal menjadi Date | Mendukung filtering dan analisis waktu. |
| Harga menjadi Decimal(12,2) | Menyimpan nilai uang dua desimal secara presisi; EDA mengonfirmasi presisi sumber. |
| Quantity menjadi Integer | Seluruh nilai positif, bulat dan dalam rentang integer. |
| ID tetap string dan tidak diubah | Identitas penghubung, bukan angka yang dihitung. |
| Nama kolom snake_case, teks relevan di-trim | Konsistensi dan kemudahan PySpark/Spark SQL. |
| Demografi tetap string | Usia dan pendapatan tersedia sebagai kategori/rentang, bukan nilai pasti. |
| `Prefer not to say` dipertahankan | Pilihan jawaban eksplisit, bukan nilai pendapatan/gender tertentu; laporkan terpisah. |

Survei diseleksi dari 23 menjadi 9 atribut: ID, usia, pendapatan, gender, wilayah tempat tinggal, pendidikan, informasi pengguna akun, ukuran rumah tangga, dan frekuensi pemesanan yang dilaporkan. Lima pertama merupakan kebutuhan langsung enam pertanyaan bisnis; empat lainnya pendukung. Kolom lain tidak relevan atau sensitif. `Q-life-changes` juga memiliki 67,32% missing; tidak diperlukan sehingga dikeluarkan tanpa menghapus responden. Survei bersih tetap memiliki 5.027 baris dan sembilan kolom tanpa missing. Data asli tetap utuh.

Setelah filtering: 5.026 ID pembelian unik, 5.027 ID survei unik, tidak ada ID pembelian tanpa pasangan, satu responden tanpa catatan pada periode 2018–2022. Bukti: [filtering](screenshots/32c_period_filtering.png), [kualitas setelah filtering](screenshots/32d_filtered_data_quality.png), [cleaning pembelian](screenshots/32b_purchases_cleaning_result.png), [cleaning survei](screenshots/33b_survey_cleaning_result.png), [join key](screenshots/34a_cleaning_join_key_validation.png), [validasi cleaning](screenshots/34b_cleaning_validation.png).

### 3.3 Feature Engineering dan Parquet antara

| Fitur | Rumus / tipe |
|---|---|
| `year` | `year(order_date)`, Integer |
| `month` | `month(order_date)`, Integer |
| `purchase_value` | `unit_price * quantity`, Decimal(23,2) |

`purchase_value` menggambarkan nilai pembelian tercatat, bukan revenue/profit Amazon. Mempertahankan granularitas catatan agar kategori dan waktu tidak hilang. Hasil: 1.810.793 × 11, total quantity 1.971.309, total nilai 43.125.629,76 USD; minimum 0,01, maksimum 6.398,95 dan rata-rata 23,815881 USD per catatan. Tidak ada tahun, bulan atau nilai pembelian yang invalid, dan tidak ada ketidaksesuaian hasil perkalian yang terdeteksi.

Data pembelian dan survei ditulis ke Parquet dengan kompresi Snappy. Format berbasis kolom mendukung pembacaan atribut yang dibutuhkan serta menyimpan tipe data. Pembacaan ulang memverifikasi dimensi, tipe, ID unik, total nilai dan quantity. Bukti: [validasi fitur](screenshots/35c_feature_engineering_validation.png), [penyimpanan](screenshots/36a_cleaned_data_storage.png), [validasi Parquet](screenshots/36b_parquet_validation.png), [ukuran](screenshots/36e_parquet_storage_size.png).

### 3.4 Data Integration

Metode: Left Join (`purchases` sebagai tabel kiri) berdasarkan `survey_response_id`, hubungan many-to-one. Tabel survei memiliki ID unik dan lebih kecil, sehingga digunakan hint `F.broadcast(survey_marked)` untuk mengurangi shuffle pada join. Penanda sementara `_survey_matched` mendeteksi baris tanpa pasangan lalu dihapus.

Hasil aktual: 1.810.793 baris, 19 kolom (11 + 9 - 1), 5.026 ID unik, 100% catatan memiliki pasangan survei; seluruh delapan atribut survei tambahan tidak kosong. Total nilai pembelian dan quantity tidak berubah. Satu responden tanpa catatan dalam periode terpilih tetap tersedia di survei bersih tetapi tidak muncul pada hasil join. Data ditulis dan dibaca kembali dari HDFS; seluruh assert program berhasil.

Bukti: [metode join](screenshots/37b_data_join_execution.png), [validasi](screenshots/38a_join_validation.png), [demografi](screenshots/38b_demographic_validation.png), [skema](screenshots/39_integrated_data_schema.png), [preview](screenshots/40_integrated_data_preview.png), [aplikasi Spark](screenshots/42_spark_job_success.png), [validasi akhir](screenshots/43a_final_data_validation.png), [HDFS health](screenshots/43b_final_hdfs_health.png).

## 4. Lokasi data dan ukuran

Semua path berikut berada di HDFS (`hdfs://namenode:8020`).

| Path | Format | Dimensi / ukuran |
|---|---|---|
| `/user/hadoop/raw/amazon-purchases.csv` | CSV | 1.850.717 × 8; 298,6 MiB |
| `/user/hadoop/raw/survey.csv` | CSV | 5.027 × 23; sekitar 1,28 MiB |
| `/user/hadoop/clean/purchases` | Parquet Snappy | 1.810.793 × 11; 136,5 MiB |
| `/user/hadoop/clean/survey` | Parquet Snappy | 5.027 × 9; 102 KiB |
| `/user/hadoop/clean/data_gabungan` | Parquet Snappy | 1.810.793 × 19; 143.289.561 byte (136,7 MiB) |

Dataset akhir terdiri dari tiga file Parquet dan satu `_SUCCESS`. HDFS fsck menunjukkan HEALTHY, tiga blok tervalidasi, missing/corrupt blocks = 0, replication factor = 1. Pengurangan ukuran dipengaruhi oleh format, kompresi, filtering dan seleksi atribut; belum ada benchmark terkontrol yang memisahkan kontribusinya.

## 5. Cara reproduksi

Jalankan dari root proyek PowerShell yang berisi compose, `config`, `jobs/`, dan data lokal yang dibutuhkan anggota 1. Ikuti ingest data mentah pada README/dokumentasi anggota 1 sebelum menjalankan kode Spark. Pastikan HDFS sehat dan raw CSV tersedia. Pada environment baru, siapkan kedua image dan konfigurasi sesuai repository.

```powershell
docker compose up -d namenode datanode spark-master spark-worker
docker compose ps
docker compose exec namenode hdfs dfs -ls /user/hadoop/raw
```

Jalankan job berurutan, periksa hasil setiap job sebelum lanjut. Contoh berikut dijalankan di PowerShell; ubah `$job` sesuai nama script pada tabel program.

```powershell
$job = '00_test_spark_hdfs.py'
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
  "/opt/jobs/$job"
```

Urutan berikutnya: `01_exploration.py`, `01b_eda_visualization.py`, `02_preprocessing.py`, `03_join_data.py`. Setelah job visualisasi, jalankan `docker compose cp spark-master:/tmp/eda_visualization.html .\docs\eda_visualization.html`. Job preprocessing dan join memakai overwrite pada path hasil masing-masing; jangan jalankan tanpa koordinasi apabila dataset itu sedang dipakai.

```powershell
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/clean/data_gabungan
docker compose exec namenode hdfs fsck /user/hadoop/clean/data_gabungan -files -blocks
```

## 6. Serah terima dan batasan

Data akhir diekspor dengan `hdfs dfs -get` melalui mount `/data`, lalu dikemas sebagai `data/processed/data_gabungan.zip` berukuran 122.726.628 byte. Empat file lokal memiliki total ukuran sama dengan HDFS (143.289.561 byte); pemeriksaan ini membuktikan kesesuaian jumlah/ukuran, bukan kesamaan checksum. Verifikasi isi setelah ekstraksi menggunakan [panduan anggota 3](panduan_anggota_3.md). Dataset dan ZIP tidak dimasukkan ke GitHub. Lihat [kamus data](data_dictionary.md) dan [laporan kualitas](data_quality_report.md) untuk aturan metrik dan keterbatasan.

Bukti: [ekspor](screenshots/44a_dataset_export.png), [validasi ukuran](screenshots/44b_export_validation.png), [paket ZIP](screenshots/44c_dataset_package.png).

Dokumentasi berdasarkan output aktual eksekusi 9–10 Desember 2026; instruksi reproduksi disusun dari konfigurasi dan command yang digunakan, belum diuji pada laptop anggota 3. Bukti screenshot dirujuk menurut nama file pada repository; isi gambar belum diperiksa satu per satu pada tahap penyusunan dokumen ini.
