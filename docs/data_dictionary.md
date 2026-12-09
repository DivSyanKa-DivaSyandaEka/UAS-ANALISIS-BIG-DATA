# Data Dictionary — Amazon E-Commerce dan Data Demografi

## Profil dataset

- Sumber: Open e-commerce 1.0, Harvard Dataverse, DOI: [10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY).
- Periode pembelian: 1 Januari 2018–31 Desember 2022.
- Granularitas: satu baris adalah satu catatan pembelian, bukan satu pesanan unik.
- Dimensi: 1.810.793 baris × 19 kolom; 5.026 ID responden unik.
- Total quantity: 1.971.309 unit; total purchase_value: 43.125.629,76 USD.
- Format: Parquet, kompresi Snappy; tiga file data; ukuran 143.289.561 byte (sekitar 136,7 MiB).
- Lokasi: `hdfs://namenode:8020/user/hadoop/clean/data_gabungan`.
- Integrasi: Left Join dengan broadcast tabel survei, menggunakan `survey_response_id`; semua catatan pembelian memiliki pasangan survei.

## Definisi atribut

| No. | Atribut akhir | Tipe Spark | Sumber | Definisi / penanganan |
|---:|---|---|---|---|
| 1 | `survey_response_id` | string | Survey ResponseID | ID responden untuk menghubungkan riwayat pembelian dan survei; bukan Order ID. |
| 2 | `order_date` | date | Order Date | Tanggal pembelian, terbatas pada 2018–2022. |
| 3 | `unit_price` | decimal(12,2) | Purchase Price Per Unit | Harga tercatat per unit produk (USD). |
| 4 | `quantity` | int | Quantity | Jumlah unit pada catatan pembelian, bilangan bulat positif. |
| 5 | `shipping_state` | string | Shipping Address State | Wilayah tujuan pengiriman; 85.834 nilai kosong ditandai `Unknown`. |
| 6 | `product_title` | string | Title | Judul produk; 89.506 nilai kosong dipertahankan sebagai null. |
| 7 | `product_code` | string | ASIN/ISBN (Product Code) | Kode produk; 963 nilai kosong dipertahankan sebagai null. |
| 8 | `category` | string | Category | Kategori produk; 89.235 nilai kosong ditandai `Unknown`. |
| 9 | `year` | int | Turunan order_date | Tahun pembelian (2018–2022). |
| 10 | `month` | int | Turunan order_date | Bulan pembelian (1–12). |
| 11 | `purchase_value` | decimal(23,2) | unit_price × quantity | Nilai pembelian tercatat (USD), bukan pendapatan atau keuntungan resmi Amazon. |
| 12 | `age_group` | string | Q-demos-age | Kelompok usia responden pada saat survei. |
| 13 | `income_group` | string | Q-demos-income | Kelompok total pendapatan rumah tangga sebelum pajak selama 12 bulan sebelum survei. |
| 14 | `gender` | string | Q-demos-gender | Gender sesuai jawaban responden. |
| 15 | `residence_state` | string | Q-demos-state | Wilayah tempat tinggal yang dilaporkan; berbeda dengan wilayah pengiriman. |
| 16 | `education_level` | string | Q-demos-education | Tingkat pendidikan tertinggi yang telah diselesaikan. |
| 17 | `account_users` | string | Q-amazon-use-howmany | Jawaban mengenai jumlah orang yang berbagi akun Amazon dan menggunakan akun untuk memesan. Pertahankan kategori asli, jangan mengasumsikan apakah angka mencakup responden tanpa memeriksa pilihan jawaban. |
| 18 | `household_size` | string | Q-amazon-use-hh-size | Jumlah orang dalam rumah tangga menurut jawaban survei. |
| 19 | `reported_purchase_frequency` | string | Q-amazon-use-how-oft | Frekuensi pemesanan pengiriman Amazon menurut responden, termasuk orang lain yang berbagi akun; bukan frekuensi yang dihitung dari catatan pembelian. |

## Aturan interpretasi

- `Unknown` bukan kategori produk atau wilayah aktual. Untuk peringkat kategori yang diketahui, keluarkan `Unknown` dari pembilang dan penyebut proporsi, serta laporkan cakupan kategori diketahui per kelompok. Untuk total pengeluaran dan frekuensi, pertahankan seluruh catatan.
- `Prefer not to say` adalah pilihan jawaban, bukan tingkat pendapatan atau gender tertentu. Laporkan tersendiri; jangan imputasi.
- Frekuensi pembelian dari data riwayat berarti jumlah catatan pembelian, bukan jumlah pesanan unik. Jumlah unit adalah SUM(quantity).
- Untuk rata-rata pengeluaran dan frekuensi per responden, agregasikan dahulu berdasarkan ID dalam kelompok/periode yang dianalisis. Nyatakan siapa yang masuk penyebut; untuk per tahun, responden aktif pada tahun itu dapat berbeda.
- Data survei merupakan karakteristik pada saat survei, bukan pengukuran demografi pada setiap tahun pembelian. Akun mungkin dipakai bersama dan panjang riwayat dapat berbeda antarresponden.
- Sebanyak 11.361 kelebihan baris identik setelah filtering dipertahankan karena tidak tersedia Order ID untuk membuktikan duplikasi. Nilai ekstrem juga dipertahankan karena belum terbukti salah; gunakan median sebagai pembanding bila diperlukan.
- Hindari menampilkan ID responden atau kombinasi demografi yang terlalu rinci pada hasil publik. Kelompok dengan sampel kecil perlu ditandai atau tidak ditampilkan; batas awal 10 responden adalah usulan penyajian, bukan jaminan kecukupan statistik.

Definisi survei merujuk pada `data/fields.csv` dari repository awal. Dimensi, skema, dan statistik merujuk pada output aktual `02_preprocessing.py`, `03_join_data.py`, serta pemeriksaan HDFS pada 9–10 Desember 2026.
