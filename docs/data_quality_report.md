# Data Quality Report — Amazon E-Commerce dan Data Demografi

## 1. Ringkasan

Sumber: Open e-commerce 1.0, Harvard Dataverse ([DOI 10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY)). Pemeriksaan menggunakan PySpark 3.5.9 dan HDFS berdasarkan output aktual EDA, preprocessing, join dan HDFS fsck pada 9–10 Desember 2026. Tujuan: memastikan dataset analisis 2018–2022 mempertahankan informasi pembelian yang valid dan memiliki pasangan demografi. Status: seluruh pemeriksaan program yang dijalankan berhasil; keterbatasan kualitas tetap ada.

| Tahap | Baris | Kolom |
|---|---:|---:|
| Pembelian mentah | 1.850.717 | 8 |
| Pembelian setelah filtering/cleaning | 1.810.793 | 8 |
| Pembelian setelah feature engineering | 1.810.793 | 11 |
| Survei mentah | 5.027 | 23 |
| Survei bersih | 5.027 | 9 |
| Dataset akhir | 1.810.793 | 19 |

## 2. Cakupan waktu

| Tahun | Catatan mentah | Keputusan |
|---:|---:|---|
| 2018 | 225.465 | Dipertahankan |
| 2019 | 266.016 | Dipertahankan |
| 2020 | 409.212 | Dipertahankan |
| 2021 | 467.870 | Dipertahankan |
| 2022 | 442.230 | Dipertahankan |
| 2023 | 39.923 | Dikecualikan |
| 2024 | 1 | Dikecualikan |
| Total | 1.850.717 | 1.810.793 dipertahankan |

Tanggal awal/akhir mentah 2018-01-01 dan 2024-08-15; seluruh tanggal valid. Rentang akhir 2018-01-01 hingga 2022-12-31. Sebanyak 39.924 catatan (2,16%) dikecualikan berdasarkan ruang lingkup analisis, bukan karena terbukti salah. Cakupan 2023–2024 belum terbukti setara dengan tahun sebelumnya. Tidak ada penghapusan baris tambahan.

## 3. Kelengkapan data

Missing didefinisikan sebagai null, string kosong/whitespace, atau literal NULL (tanpa membedakan huruf besar-kecil). Pada EDA akhir seluruh missing yang ditemukan pada CSV telah terbaca sebagai null. Tabel ini membandingkan jumlah missing pada data mentah, data setelah filtering, dan hasil cleaning pembelian. Persentase menggunakan jumlah baris pada tahap masing-masing.

| Atribut | Mentah (n) | Mentah (%) | Setelah filter (n) | Setelah filter (%) | Setelah cleaning (null/kosong) | Keputusan |
|---|---:|---:|---:|---:|---:|---|
| Title | 89.740 | 4,85 | 89.506 | 4,94 | 89.506 | Null |
| Category | 89.458 | 4,83 | 89.235 | 4,93 | 0 | Unknown (89.235) |
| Shipping Address State | 87.812 | 4,74 | 85.834 | 4,74 | 0 | Unknown (85.834) |
| ASIN/ISBN (Product Code) | 973 | 0,05 | 963 | 0,05 | 963 | Null |
| Order Date | 0 | 0 | 0 | 0 | 0 | Date |
| Purchase Price Per Unit | 0 | 0 | 0 | 0 | 0 | Decimal(12,2) |
| Quantity | 0 | 0 | 0 | 0 | 0 | Integer |
| Survey ResponseID | 0 | 0 | 0 | 0 | 0 | String |

Catatan: `Unknown` merupakan penanda ketidaktersediaan informasi, bukan pemulihan nilai asli. Jumlah missing antaratribut dapat tumpang tindih; jangan menjumlahkannya sebagai jumlah baris unik bermasalah. Pemilihan strategi dan alasannya dijelaskan dalam [spark_processing.md](spark_processing.md). Pemeriksaan null/Unknown di atas dilakukan pada pembelian bersih sebelum join; setelah join program memeriksa demografi, dimensi, tipe, nilai total, quantity, dan periode, bukan menghitung ulang seluruh missing pembelian.

### 3.1 Data survei

`Q-life-changes`: 3.384 missing dari 5.027 (67,32%). Sebanyak 22 atribut lainnya tidak memiliki missing pada EDA. Kolom tersebut tidak diperlukan untuk pertanyaan bisnis; dikecualikan bersama 13 atribut lain yang tidak digunakan. Sembilan atribut terpilih memiliki missing = 0. Seluruh 5.027 responden dipertahankan pada survei bersih. Pada dataset gabungan, seluruh delapan kolom tambahan dari survei juga lolos pemeriksaan missing.

`Prefer not to say` tetap dipertahankan sebagai jawaban eksplisit; bukan kategori pendapatan tertentu, bukan bukti bahwa informasi demografi sebenarnya diketahui.

## 4. Keunikan dan integritas referensial

| Indikator | Mentah | Setelah filtering, sebelum cleaning |
|---|---:|---:|
| Catatan pembelian | 1.850.717 | 1.810.793 |
| Baris unik (seluruh 8 atribut asli) | 1.839.093 | 1.799.432 |
| Kelebihan baris identik | 11.624 | 11.361 |
| Persentase kelebihan baris identik | 0,63% | 0,63% |
| ID unik pembelian | 5.027 | 5.026 |
| ID unik survei | 5.027 | 5.027 |
| ID survei berulang | 0 | 0 |
| ID pembelian tidak cocok | 0 | 0 |
| Responden tanpa catatan | 0 | 1 |

Kelebihan baris identik didefinisikan sebagai jumlah baris dikurangi jumlah baris distinct, bukan jumlah kelompok duplikat. Nilai 11.361 dihitung sebelum normalisasi teks/konversi tipe; jumlah baris identik setelah normalisasi belum dihitung ulang. Tidak tersedia Order ID untuk memastikan duplikasi transaksi sehingga tidak dilakukan deduplikasi. Keputusan dapat menyebabkan estimasi terlalu tinggi jika terdapat duplikasi pencatatan sebenarnya; sebaliknya, penghapusan dapat menghilangkan pembelian sah.

Left Join dan broadcast pada tabel survei menghasilkan 1.810.793 catatan dengan pasangan (100%); tidak ada catatan tanpa pasangan. Satu responden tanpa catatan pada periode analisis tetap disimpan dalam survei bersih.

## 5. Validitas numerik dan tipe data

Hasil EDA data mentah: tanggal tidak valid 0; harga tidak valid, negatif, nol masing-masing 0; quantity tidak valid, negatif, nol, pecahan masing-masing 0. Harga memiliki maksimal dua digit desimal signifikan dan tidak ditemukan format harga nonstandar pada pemeriksaan yang dijalankan.

| Statistik data mentah | Harga/unit (USD) | Quantity (unit) |
|---|---:|---:|
| Minimum | 0,01 | 1 |
| Q1 | 8,47 | 1 |
| Median | 13,99 | 1 |
| Q3 | 23,75 | 1 |
| Maksimum | 6.398,95 | 339 |
| Mean | 22,659063 | 1,088636 |
| Standar deviasi | 45,999671 | 0,779534 |

Dengan aturan IQR pada statistik mentah, batas atas harga adalah 46,67 USD; quantity memiliki IQR 0 sehingga nilai di atas 1 dapat ditandai sebagai outlier. Aturan tersebut bukan bukti kesalahan data. Nilai ekstrem dipertahankan; jumlah outlier dan dampaknya terhadap hasil analisis belum diuji secara terpisah.

Setelah cleaning: invalid date, price, quantity dan missing ID semuanya 0. Setelah feature engineering: invalid year, month, purchase_value dan incorrect_purchase_value semuanya 0. Skema akhir: lihat [data_dictionary.md](data_dictionary.md).

## 6. Distribusi demografi dan implikasi analisis

EDA mentah mencakup 5.027 responden: usia 18–24 (768), 25–34 (1.813), 35–44 (1.240), 45–54 (677), 55–64 (374), 65+ (155). Distribusi pendapatan dan pendidikan tersedia dalam [visualisasi EDA](eda_visualization.html). Angka mentah tidak langsung digunakan sebagai pembagi kelompok setelah filtering.

Distribusi gender pada 5.026 responden dengan catatan 2018–2022:

| Gender | Responden | Persentase |
|---|---:|---:|
| Female | 2.589 | 51,51% |
| Male | 2.310 | 45,96% |
| Other | 116 | 2,31% |
| Prefer not to say | 11 | 0,22% |

Terdapat 52 kategori wilayah tempat tinggal; empat kategori memiliki kurang dari 10 responden. Wilayah terbanyak adalah California (505), Texas (384), Florida (327), dan New York (300). Ini distribusi responden, bukan jumlah catatan pembelian. Kombinasi wilayah dan pendapatan dapat menghasilkan segmen kecil. Batas awal 10 responden per segmen untuk penyajian adalah usulan, bukan jaminan kecukupan statistik; tidak digunakan sebagai filter preprocessing. Bukti: [gender](screenshots/33c_gender_distribution.png), [wilayah](screenshots/33d_residence_distribution.png).

## 7. Konsistensi sebelum dan sesudah integrasi

| Indikator | Pembelian setelah fitur | Dataset gabungan | Parquet akhir dibaca kembali |
|---|---:|---:|---:|
| Catatan | 1.810.793 | 1.810.793 | 1.810.793 |
| Kolom | 11 | 19 | 19 |
| ID unik | 5.026 | 5.026 | 5.026 |
| Total quantity | 1.971.309 | 1.971.309 | 1.971.309 |
| Total purchase_value (USD) | 43.125.629,76 | 43.125.629,76 | 43.125.629,76 |

Validasi skema dan tipe berhasil. Tanggal minimum/maksimum Parquet akhir adalah 2018-01-01 dan 2022-12-31. Semua atribut demografi tambahan bebas missing menurut pemeriksaan yang dilakukan. Total dan dimensi yang sama merupakan pemeriksaan konsistensi agregat; bukan pembuktian identitas setiap baris secara independen.

## 8. Penyimpanan dan ekspor

| Pemeriksaan | Hasil |
|---|---|
| Lokasi HDFS | `/user/hadoop/clean/data_gabungan` |
| Format | Parquet + Snappy |
| File data / penanda | 3 / 1 (`_SUCCESS`) |
| Ukuran | 143.289.561 byte (136,7 MiB) |
| HDFS fsck | HEALTHY |
| Blok tervalidasi / missing / corrupt | 3 / 0 / 0 |
| Replication factor | 1; tidak menyediakan redundansi antar-DataNode |
| Ekspor lokal | Empat file, 143.289.561 byte |
| ZIP | 122.726.628 byte |

Kesesuaian jumlah/ukuran file ekspor terverifikasi; checksum dan hasil ekstraksi ZIP di laptop penerima belum diperiksa. Dataset akhir memenuhi ambang satu juta baris. Data mentah tidak ditimpa.

## 9. Keterbatasan dan panduan penggunaan

- Data hanya mewakili responden/akun yang tercakup; jangan menggeneralisasi ke semua konsumen Amazon. Demografi diukur saat survei, bukan tiap tahun riwayat. Akun dapat digunakan bersama dan durasi cakupan riwayat dapat berbeda antarresponden.
- Frekuensi dihitung dari jumlah catatan, bukan pesanan unik. Jumlah unit memakai SUM(quantity). Rata-rata pengeluaran per responden memakai total nilai per ID lalu rata-rata pada populasi/kelompok/periode yang ditentukan.
- Untuk peringkat kategori yang diketahui, keluarkan `Unknown` dan laporkan cakupan kategori per kelompok; untuk total nilai dan frekuensi pertahankan seluruh catatan. `Prefer not to say` dilaporkan tersendiri. Gunakan proporsi dalam kelompok agar kelompok besar tidak otomatis mendominasi.
- Pembatasan periode, baris identik yang tidak dibuang, nilai ekstrem, missing kategorikal dan kelompok kecil harus dijelaskan. Sensitivitas terhadap deduplikasi dan outlier belum diuji.
- Hindari menampilkan ID dan kombinasi demografi kecil pada hasil publik; dataset ZIP hanya dibagikan terbatas kepada kelompok.

## 10. Bukti pemeriksaan

| Pemeriksaan | Screenshot |
|---|---|
| EDA missing | [27a](screenshots/27a_purchases_missing_values.png), [27b](screenshots/27b_survey_missing_values.png) |
| Duplikat, format, presisi | [28](screenshots/28_duplicate_analysis.png), [29a](screenshots/29a_data_format_validation.png), [29b](screenshots/29b_descriptive_statistics.png), [29c](screenshots/29c_price_precision.png) |
| Periode dan kualitas | [32c](screenshots/32c_period_filtering.png), [32d](screenshots/32d_filtered_data_quality.png) |
| Cleaning | [32b](screenshots/32b_purchases_cleaning_result.png), [33b](screenshots/33b_survey_cleaning_result.png), [34b](screenshots/34b_cleaning_validation.png) |
| Join key | [31](screenshots/31_join_key_analysis.png), [34a](screenshots/34a_cleaning_join_key_validation.png) |
| Feature engineering | [35c](screenshots/35c_feature_engineering_validation.png) |
| Parquet antara | [36b](screenshots/36b_parquet_validation.png) |
| Join dan demografi | [38a](screenshots/38a_join_validation.png), [38b](screenshots/38b_demographic_validation.png) |
| Validasi akhir dan HDFS | [43a](screenshots/43a_final_data_validation.png), [43b](screenshots/43b_final_hdfs_health.png) |
| Ekspor dan paket | [44b](screenshots/44b_export_validation.png), [44c](screenshots/44c_dataset_package.png) |

Kesimpulan: dataset memenuhi pemeriksaan kualitas yang diterapkan dan siap digunakan untuk analisis deskriptif sesuai ruang lingkup, dengan batasan di atas. Nama screenshot mengikuti daftar file yang dikirim anggota 2; isi gambar belum diperiksa satu per satu saat menyusun laporan.
