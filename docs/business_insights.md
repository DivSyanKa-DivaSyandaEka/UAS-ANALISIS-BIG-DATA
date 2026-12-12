# Business Insights dan Rekomendasi Bisnis

## 1. Gambaran Umum Analisis

Analisis ini bertujuan untuk mengetahui pola pembelian konsumen Amazon berdasarkan karakteristik demografi, seperti usia, pendapatan rumah tangga, gender, dan wilayah tempat tinggal, serta melihat perubahan aktivitas pembelian selama periode 2018–2022.

Dataset yang digunakan berasal dari Open e-commerce 1.0 yang tersedia di Harvard Dataverse dengan DOI [10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY). Data riwayat pembelian digabungkan dengan data survei demografi sehingga menghasilkan dataset yang dapat digunakan untuk menganalisis perilaku pembelian berdasarkan karakteristik responden.

### 1.1 Ringkasan Dataset

| Keterangan | Hasil |
|---|---:|
| Periode analisis | 2018–2022 |
| Jumlah catatan pembelian | 1.810.793 |
| Jumlah atribut | 19 |
| Jumlah responden dengan catatan pembelian | 5.026 |
| Jumlah unit produk | 1.971.309 |
| Total nilai pembelian (USD) | 43.125.629,76 |

### 1.2 Pendekatan Analisis

Analisis dilakukan menggunakan Apache Spark terhadap dataset gabungan yang tersimpan di Hadoop Distributed File System (HDFS). Hasil agregasi disimpan dalam format Parquet dan diekspor ke dalam 14 file CSV untuk kebutuhan visualisasi.

Visualisasi dilakukan menggunakan Python dengan bantuan Pandas, Matplotlib, dan Seaborn melalui Jupyter Notebook. Sebanyak 16 grafik dihasilkan untuk menjawab enam pertanyaan bisnis.

Beberapa metrik utama yang digunakan dalam analisis adalah:

- Jumlah catatan pembelian.
- Jumlah unit produk.
- Total nilai pembelian.
- Rata-rata pengeluaran per responden.
- Rata-rata frekuensi pembelian per responden.
- Persentase pembelian berdasarkan kategori produk.
- Jumlah responden dan responden aktif.

Frekuensi pembelian dalam analisis ini mengacu pada jumlah catatan pembelian, bukan jumlah pesanan unik. Seluruh nilai pengeluaran menggunakan satuan United States Dollar (USD).

## 2. Hasil Analisis Pertanyaan Bisnis

### 2.1 Q1 — Preferensi Kategori Produk Berdasarkan Usia

**Pertanyaan bisnis:**

Bagaimana perbedaan preferensi kategori produk berdasarkan kelompok usia konsumen Amazon?

**Hasil analisis:**

- Kategori ABIS_BOOK menempati peringkat pertama pada seluruh kelompok usia.
- Persentase pembelian kategori ABIS_BOOK tertinggi terdapat pada kelompok usia 18–24 tahun, yaitu sebesar 6,84%.
- Kategori PET_FOOD menempati peringkat kedua pada seluruh kelompok usia mulai dari 35 tahun.
- Cakupan kategori produk yang diketahui pada setiap kelompok usia berada pada kisaran 94,07% hingga 95,29%.

Hasil tersebut menunjukkan bahwa beberapa kelompok usia memiliki preferensi kategori produk yang serupa, meskipun persentase pembeliannya berbeda.

Persentase kategori dihitung berdasarkan catatan pembelian dengan kategori produk yang diketahui pada masing-masing kelompok usia.

### 2.2 Q2 — Pengeluaran dan Frekuensi Pembelian Berdasarkan Pendapatan

**Pertanyaan bisnis:**

Bagaimana perbedaan rata-rata pengeluaran dan frekuensi pembelian konsumen Amazon berdasarkan tingkat pendapatan rumah tangga?

**Hasil analisis:**

| Kelompok pendapatan (USD) | Rata-rata pengeluaran (USD) | Rata-rata frekuensi |
|---|---:|---:|
| Kurang dari 25.000 | 5.299,23 | 249,45 |
| 25.000–49.999 | 6.424,21 | 287,62 |
| 50.000–74.999 | 8.012,36 | 338,68 |
| 75.000–99.999 | 9.319,44 | 384,46 |
| 100.000–149.999 | 11.901,99 | 481,69 |
| 150.000 atau lebih | 13.957,31 | 530,60 |
| Tidak menjawab | 5.165,23 | 256,89 |

Pada kelompok responden yang memberikan informasi pendapatan, terlihat bahwa kelompok dengan pendapatan lebih tinggi memiliki rata-rata pengeluaran dan frekuensi pembelian yang lebih tinggi.

Kelompok pendapatan USD 150.000 atau lebih memiliki nilai tertinggi pada kedua metrik, sedangkan kelompok pendapatan kurang dari USD 25.000 memiliki nilai terendah di antara kelompok dengan informasi pendapatan yang diketahui.

### 2.3 Q3 — Pola Pembelian Berdasarkan Gender

**Pertanyaan bisnis:**

Bagaimana perbedaan pola pembelian dan preferensi kategori produk konsumen Amazon berdasarkan gender?

**Hasil analisis:**

| Gender | Jumlah responden | Rata-rata pengeluaran (USD) | Rata-rata frekuensi |
|---|---:|---:|---:|
| Perempuan | 2.589 | 8.929,19 | 407,00 |
| Laki-laki | 2.310 | 8.339,22 | 313,13 |
| Lainnya | 116 | 6.166,71 | 279,18 |
| Tidak menjawab | 11 | 2.637,95 | 124,55 |

Kategori ABIS_BOOK menempati peringkat pertama pada kelompok perempuan, laki-laki, dan lainnya.

Perbedaan terlihat pada kategori peringkat kedua, yaitu PET_FOOD pada kelompok perempuan dan lainnya, serta GIFT_CARD pada kelompok laki-laki.

Kelompok perempuan memiliki rata-rata pengeluaran dan frekuensi pembelian tertinggi pada dataset yang dianalisis. Namun, jumlah responden yang berbeda pada setiap kelompok perlu diperhatikan dalam membandingkan hasil tersebut.

Kelompok yang tidak memberikan informasi gender tetap disertakan dalam analisis pengeluaran dan frekuensi pembelian, tetapi tidak ditampilkan pada grafik lima kategori teratas karena tidak memenuhi batas minimum responden per kategori.

### 2.4 Q4 — Tren Pembelian Tahunan Berdasarkan Usia dan Pendapatan

**Pertanyaan bisnis:**

Bagaimana perubahan tren jumlah dan nilai pembelian konsumen Amazon selama periode 2018–2022 berdasarkan kelompok usia dan tingkat pendapatan rumah tangga?

**Hasil analisis:**

| Tahun | Responden aktif | Catatan pembelian | Jumlah unit | Total pengeluaran (USD) |
|---|---:|---:|---:|---:|
| 2018 | 4.281 | 225.465 | 243.166 | 5.505.384,55 |
| 2019 | 4.520 | 266.016 | 288.643 | 6.435.336,67 |
| 2020 | 4.723 | 409.212 | 448.380 | 9.338.033,52 |
| 2021 | 4.862 | 467.870 | 509.412 | 11.120.069,65 |
| 2022 | 4.868 | 442.230 | 481.708 | 10.726.805,37 |

Jumlah pembelian dan total pengeluaran meningkat dari tahun 2018 hingga mencapai nilai tertinggi pada tahun 2021. Pada tahun 2022, kedua metrik tersebut mengalami penurunan meskipun jumlah responden aktif sedikit meningkat.

Rata-rata pengeluaran per responden aktif juga mengalami penurunan dari USD 2.287,14 pada tahun 2021 menjadi USD 2.203,53 pada tahun 2022.

Berdasarkan kelompok usia, kelompok 25–34 tahun memiliki jumlah catatan pembelian dan total pengeluaran tertinggi selama tahun 2020–2022. Sementara itu, kelompok usia 45–54 tahun memiliki rata-rata frekuensi pembelian tertinggi pada setiap tahun.

Berdasarkan pendapatan, kelompok dengan pendapatan USD 150.000 atau lebih memiliki rata-rata pengeluaran dan frekuensi pembelian tertinggi selama periode analisis. Rata-rata pengeluaran kelompok tersebut masih mengalami peningkatan hingga mencapai USD 3.615,30 pada tahun 2022.

### 2.5 Q5 — Segmentasi Berdasarkan Usia dan Pendapatan

**Pertanyaan bisnis:**

Segmen konsumen berdasarkan kombinasi kelompok usia dan tingkat pendapatan rumah tangga manakah yang memiliki rata-rata nilai pembelian dan frekuensi pembelian tertinggi per responden?

**Hasil analisis:**

Terdapat 42 kombinasi kelompok usia dan pendapatan. Sebanyak 38 segmen dapat ditampilkan dalam visualisasi, sedangkan 35 segmen memenuhi syarat untuk dimasukkan dalam ranking.

Segmen dengan rata-rata pengeluaran dan frekuensi pembelian tertinggi memiliki karakteristik sebagai berikut.

| Keterangan | Hasil |
|---|---|
| Kelompok usia | 45–54 tahun |
| Pendapatan rumah tangga | USD 150.000 atau lebih |
| Jumlah responden | 90 |
| Rata-rata pengeluaran (USD) | 16.722,18 |
| Rata-rata frekuensi pembelian | 631,91 |
| Ranking pengeluaran | 1 |
| Ranking frekuensi | 1 |

Meskipun kedua ranking memiliki segmen peringkat pertama yang sama, terdapat perbedaan urutan pada peringkat berikutnya.

Selain itu, kelompok usia 35–44 tahun yang tidak memberikan informasi pendapatan memiliki rata-rata frekuensi pembelian sebesar 663,90. Kelompok tersebut tidak dimasukkan dalam ranking karena tingkat pendapatannya tidak diketahui.

### 2.6 Q6 — Segmentasi Berdasarkan Wilayah dan Pendapatan

**Pertanyaan bisnis:**

Bagaimana perbedaan preferensi kategori produk dan rata-rata pengeluaran per responden berdasarkan wilayah tempat tinggal dan tingkat pendapatan rumah tangga?

**Hasil analisis:**

Terdapat 327 kombinasi wilayah dan pendapatan. Sebanyak 154 segmen dapat digunakan untuk visualisasi dan 153 segmen memenuhi syarat untuk dimasukkan dalam ranking pengeluaran.

Analisis preferensi kategori produk ditampilkan pada lima segmen dengan jumlah responden terbesar yang memenuhi syarat.

| Wilayah | Pendapatan (USD) | Responden | Kategori teratas |
|---|---|---:|---|
| Texas | 25.000–49.999 | 113 | ABIS_BOOK |
| California | 50.000–74.999 | 105 | ABIS_BOOK |
| California | 25.000–49.999 | 96 | ABIS_BOOK |
| Florida | 25.000–49.999 | 89 | ABIS_BOOK |
| Texas | 50.000–74.999 | 81 | ABIS_BOOK |

Kategori ABIS_BOOK menempati peringkat pertama pada kelima segmen tersebut. Namun, terdapat perbedaan pada kategori berikutnya, seperti PET_FOOD, NUTRITIONAL_SUPPLEMENT, GIFT_CARD, dan PHYSICAL_MOVIE.

Sementara itu, tiga segmen dengan rata-rata pengeluaran tertinggi adalah sebagai berikut.

| Ranking | Wilayah | Pendapatan (USD) | Responden | Rata-rata pengeluaran (USD) |
|---:|---|---|---:|---:|
| 1 | Massachusetts | 150.000 atau lebih | 20 | 18.473,89 |
| 2 | Pennsylvania | 150.000 atau lebih | 24 | 17.235,38 |
| 3 | Wisconsin | 100.000–149.999 | 21 | 16.515,72 |

Seluruh segmen yang masuk dalam sepuluh peringkat pengeluaran tertinggi memiliki pendapatan USD 100.000 atau lebih.

Namun, jumlah responden pada segmen tersebut relatif kecil. Oleh karena itu, tingginya rata-rata pengeluaran belum tentu menunjukkan bahwa wilayah tersebut memiliki potensi pasar terbesar secara keseluruhan.

## 3. Business Insights

Berdasarkan hasil analisis enam pertanyaan bisnis, terdapat beberapa informasi yang dapat digunakan untuk memahami pola pembelian responden dan mendukung pengambilan keputusan bisnis.

### 3.1 Preferensi Produk Berdasarkan Usia

Kategori ABIS_BOOK menjadi kategori yang paling banyak dibeli berdasarkan jumlah catatan pembelian pada seluruh kelompok usia. Hal ini menunjukkan bahwa kategori tersebut memiliki daya tarik yang cukup luas pada responden yang dianalisis.

Kategori PET_FOOD juga memiliki posisi yang cukup tinggi, terutama pada kelompok usia 35 tahun ke atas. Temuan ini menunjukkan bahwa segmentasi berdasarkan usia dapat membantu menentukan kategori produk yang sesuai untuk ditawarkan kepada kelompok pelanggan tertentu.

### 3.2 Perbedaan Pola Pembelian Berdasarkan Pendapatan

Kelompok dengan pendapatan lebih tinggi cenderung memiliki rata-rata pengeluaran dan frekuensi pembelian yang lebih tinggi.

Hal ini menunjukkan bahwa pendapatan dapat menjadi salah satu karakteristik yang dipertimbangkan dalam menentukan segmentasi pelanggan. Kelompok dengan pendapatan tinggi memiliki potensi nilai pembelian yang lebih besar, sedangkan kelompok dengan pendapatan lebih rendah dapat menjadi target penawaran dengan harga yang lebih terjangkau.

### 3.3 Perbedaan Pola Pembelian Berdasarkan Gender

Kelompok perempuan memiliki rata-rata pengeluaran dan frekuensi pembelian tertinggi pada dataset yang dianalisis. Meskipun demikian, terdapat persamaan preferensi kategori produk antara kelompok perempuan, laki-laki, dan lainnya.

Perbedaan pada kategori produk berikutnya menunjukkan bahwa preferensi pelanggan tidak sepenuhnya sama. Informasi gender dapat digunakan sebagai salah satu pertimbangan dalam personalisasi penawaran, tetapi sebaiknya tetap dikombinasikan dengan riwayat pembelian dan karakteristik pelanggan lainnya.

### 3.4 Perubahan Aktivitas Pembelian dari Tahun ke Tahun

Aktivitas pembelian meningkat hingga tahun 2021, kemudian mengalami penurunan pada tahun 2022. Penurunan tersebut terjadi meskipun jumlah responden aktif sedikit meningkat.

Temuan ini menunjukkan bahwa jumlah pelanggan aktif saja belum cukup untuk menggambarkan perkembangan aktivitas pembelian. Rata-rata pengeluaran dan frekuensi pembelian per pelanggan juga perlu diperhatikan.

Selain itu, kelompok usia 25–34 tahun memiliki kontribusi total pembelian yang tinggi, sedangkan kelompok usia 45–54 tahun memiliki rata-rata frekuensi pembelian tertinggi. Kedua kelompok tersebut memiliki karakteristik yang berbeda meskipun sama-sama menunjukkan aktivitas pembelian yang tinggi.

### 3.5 Identifikasi Segmen Pelanggan Bernilai Tinggi

Kelompok usia 45–54 tahun dengan pendapatan USD 150.000 atau lebih merupakan segmen dengan rata-rata pengeluaran dan frekuensi pembelian tertinggi di antara segmen usia dan pendapatan yang memenuhi syarat ranking.

Segmen tersebut dapat dipertimbangkan sebagai kelompok pelanggan bernilai tinggi berdasarkan aktivitas pembelian historisnya.

Penggabungan karakteristik usia dan pendapatan memberikan informasi yang lebih spesifik dibandingkan analisis yang hanya menggunakan salah satu karakteristik demografi.

### 3.6 Perbedaan Potensi Segmen Berdasarkan Wilayah dan Pendapatan

Kelima segmen wilayah dan pendapatan dengan jumlah responden terbesar memiliki kategori produk peringkat pertama yang sama, tetapi menunjukkan perbedaan pada kategori produk berikutnya.

Sementara itu, segmen dengan rata-rata pengeluaran tertinggi didominasi oleh kelompok pendapatan USD 100.000 atau lebih.

Temuan ini menunjukkan bahwa kombinasi wilayah dan pendapatan dapat membantu menentukan strategi penawaran produk yang lebih spesifik. Namun, rata-rata pengeluaran yang tinggi perlu dipertimbangkan bersama jumlah pelanggan agar tidak terjadi kesalahan dalam menentukan prioritas pasar.

## 4. Rekomendasi Bisnis

Berdasarkan business insights yang diperoleh, terdapat beberapa rekomendasi yang dapat dipertimbangkan untuk mendukung strategi pemasaran, segmentasi pelanggan, dan pengembangan bisnis.

### 4.1 Penawaran Produk Berdasarkan Kelompok Usia (Q1)

Kategori ABIS_BOOK dapat dipertimbangkan sebagai salah satu kategori utama dalam promosi kepada berbagai kelompok usia.

Selain itu, promosi kategori PET_FOOD dapat diuji pada kelompok usia 35 tahun ke atas karena kategori tersebut memiliki posisi yang cukup tinggi pada kelompok usia tersebut.

Strategi ini dapat dikombinasikan dengan riwayat pembelian pelanggan agar penawaran produk menjadi lebih relevan.

### 4.2 Strategi Pemasaran Berdasarkan Pendapatan (Q2)

Strategi pemasaran dapat disesuaikan dengan karakteristik kelompok pendapatan pelanggan.

Pada kelompok pendapatan tinggi, perusahaan dapat menguji penawaran produk premium, paket produk, atau program loyalitas dengan manfaat tambahan.

Pada kelompok pendapatan yang lebih rendah, perusahaan dapat menguji penawaran berupa diskon, produk dengan harga terjangkau, atau promosi bundling.

Penerapan strategi tersebut tetap perlu dievaluasi untuk mengetahui respons pelanggan terhadap setiap jenis penawaran.

### 4.3 Personalisasi Penawaran Produk (Q3)

Perbedaan preferensi kategori produk berdasarkan gender dapat digunakan sebagai informasi tambahan dalam mengembangkan rekomendasi produk.

Namun, personalisasi sebaiknya tidak hanya didasarkan pada gender. Riwayat pembelian dan minat pelanggan perlu menjadi pertimbangan utama agar rekomendasi produk lebih sesuai dengan kebutuhan masing-masing pelanggan.

### 4.4 Pemantauan Aktivitas dan Retensi Pelanggan (Q4)

Perusahaan dapat melakukan pemantauan terhadap jumlah pelanggan aktif, rata-rata pengeluaran, dan frekuensi pembelian secara berkala.

Penurunan aktivitas pembelian pada tahun 2022 dapat menjadi dasar untuk melakukan analisis lanjutan mengenai perubahan perilaku pelanggan.

Program retensi, seperti promosi pembelian ulang dan program loyalitas, dapat diuji untuk mengetahui apakah strategi tersebut mampu meningkatkan aktivitas pembelian pelanggan.

### 4.5 Pengembangan Program Loyalitas untuk Segmen Bernilai Tinggi (Q5)

Kelompok usia 45–54 tahun dengan pendapatan USD 150.000 atau lebih dapat dipertimbangkan sebagai salah satu target awal dalam pengujian program loyalitas.

Program tersebut dapat berupa penawaran eksklusif, manfaat tambahan bagi pelanggan aktif, atau rekomendasi produk yang disesuaikan dengan riwayat pembelian.

Pemilihan pelanggan untuk program loyalitas sebaiknya tetap mempertimbangkan nilai dan frekuensi pembelian aktual, bukan hanya karakteristik demografi.

### 4.6 Strategi Penawaran Berdasarkan Wilayah dan Pendapatan (Q6)

Perusahaan dapat mempertimbangkan penyesuaian promosi produk berdasarkan preferensi kategori pada setiap segmen wilayah dan pendapatan.

Segmen dengan jumlah responden yang lebih besar dapat menjadi titik awal untuk pengujian strategi pemasaran karena memiliki lebih banyak observasi dalam dataset.

Sementara itu, segmen dengan rata-rata pengeluaran tinggi dapat dipertimbangkan untuk pengujian penawaran produk premium.

Sebelum menentukan wilayah prioritas, perusahaan perlu mempertimbangkan ukuran pasar, jumlah pelanggan, biaya pemasaran, dan potensi keuntungan yang tidak seluruhnya tersedia dalam dataset ini.

### 4.7 Ringkasan Rekomendasi dan KPI Evaluasi

| Pertanyaan bisnis | Rekomendasi utama | KPI evaluasi yang diusulkan |
|---|---|---|
| Q1 | Penawaran kategori produk berdasarkan usia | Category conversion rate dan penjualan per kategori |
| Q2 | Penyesuaian strategi penawaran berdasarkan pendapatan | Rata-rata pengeluaran dan margin keuntungan |
| Q3 | Personalisasi rekomendasi produk | Recommendation conversion rate |
| Q4 | Pemantauan aktivitas dan program retensi pelanggan | Pelanggan aktif, frekuensi pembelian, dan repeat purchase rate |
| Q5 | Pengujian program loyalitas pada segmen bernilai tinggi | Loyalty participation rate dan pengeluaran per pelanggan |
| Q6 | Penyesuaian strategi pemasaran berdasarkan wilayah dan pendapatan | Regional conversion rate dan pengeluaran per pelanggan |

KPI tersebut merupakan indikator yang diusulkan untuk mengevaluasi keberhasilan strategi apabila rekomendasi diterapkan. Beberapa indikator, seperti rata-rata pengeluaran, jumlah responden aktif, dan frekuensi pembelian, telah dihitung dalam analisis ini dan dapat digunakan sebagai acuan awal.

Sementara itu, indikator lainnya memerlukan data tambahan, seperti data kunjungan, interaksi promosi, biaya pemasaran, keuntungan, dan keikutsertaan pelanggan dalam program loyalitas. Efektivitas rekomendasi bisnis belum diuji dalam analisis ini.

## 5. Keterbatasan Analisis

Dalam pelaksanaan analisis ini, terdapat beberapa keterbatasan yang perlu diperhatikan dalam memahami hasil dan menggunakan rekomendasi bisnis.

### 5.1 Keterbatasan Cakupan Dataset

Dataset yang digunakan hanya mencakup riwayat pembelian selama periode 2018–2022 dari responden Amazon yang berpartisipasi dalam pengumpulan data.

Oleh karena itu, hasil analisis belum tentu mewakili seluruh konsumen Amazon, baik di Amerika Serikat maupun di wilayah lainnya. Hasil analisis juga belum tentu menggambarkan kondisi pasar setelah tahun 2022.

### 5.2 Keterbatasan Informasi Demografi

Informasi usia, pendapatan rumah tangga, gender, dan wilayah tempat tinggal diperoleh dari data survei.

Karakteristik demografi tersebut menggambarkan kondisi responden pada saat survei dan bukan kondisi pada setiap tahun pembelian. Sebagai contoh, kelompok usia dan pendapatan responden yang digunakan dalam analisis tahun 2018 belum tentu sama dengan kondisi sebenarnya pada tahun tersebut.

Selain itu, satu akun Amazon dapat digunakan oleh lebih dari satu anggota rumah tangga sehingga aktivitas pembelian belum tentu seluruhnya dilakukan oleh responden yang mengisi survei.

### 5.3 Keterbatasan Informasi Transaksi dan Kategori Produk

Dataset tidak memiliki informasi identitas pesanan yang dapat digunakan untuk menghitung jumlah pesanan unik secara langsung. Oleh karena itu, frekuensi pembelian dihitung berdasarkan jumlah catatan pembelian.

Terdapat pula sejumlah catatan pembelian dengan kategori produk yang tidak diketahui. Catatan tersebut tetap digunakan dalam analisis pengeluaran dan frekuensi pembelian, tetapi tidak digunakan dalam perhitungan persentase preferensi kategori produk.

### 5.4 Perbedaan Jumlah Responden Antarsegmen

Jumlah responden pada setiap kelompok usia, pendapatan, gender, dan wilayah tidak sama. Perbedaan tersebut dapat memengaruhi hasil perbandingan, terutama pada segmen dengan jumlah responden yang relatif kecil.

Untuk mengurangi risiko interpretasi terhadap segmen yang terlalu kecil, visualisasi dan ranking pada analisis segmentasi menerapkan batas minimum 10 responden sesuai ketentuan analisis.

Meskipun demikian, batas minimum tersebut tidak menjamin bahwa setiap segmen memiliki tingkat representasi atau keandalan statistik yang sama.

Pada analisis segmentasi usia dan pendapatan, kelompok yang tidak memberikan informasi pendapatan tidak dimasukkan dalam ranking. Pada segmentasi wilayah dan pendapatan, ranking hanya mencakup segmen dengan informasi wilayah dan pendapatan yang diketahui.

### 5.5 Keterbatasan Metode Analisis

Analisis yang dilakukan bersifat deskriptif, yaitu bertujuan untuk mengetahui pola, perbedaan, dan kecenderungan berdasarkan data historis.

Hasil analisis tidak digunakan untuk membuktikan hubungan sebab-akibat maupun memprediksi perilaku pembelian pada masa mendatang. Perbedaan pengeluaran berdasarkan pendapatan, usia, atau gender tidak secara langsung membuktikan bahwa karakteristik tersebut menjadi penyebab perbedaan perilaku pembelian.

Rekomendasi bisnis yang dihasilkan masih berupa usulan yang memerlukan pengujian dan evaluasi lebih lanjut.

### 5.6 Keterbatasan Informasi Bisnis

Dataset berfokus pada riwayat pembelian dan karakteristik demografi responden. Beberapa informasi bisnis lainnya, seperti biaya operasional, margin keuntungan, biaya pemasaran, interaksi pelanggan, dan respons terhadap promosi, tidak tersedia dalam analisis.

Oleh karena itu, hasil analisis belum dapat digunakan untuk menentukan keuntungan perusahaan, efektivitas promosi, atau potensi pasar secara menyeluruh.

## 6. Kesimpulan

Berdasarkan analisis yang telah dilakukan terhadap 1.810.793 catatan pembelian dari 5.026 responden selama periode 2018–2022, diperoleh informasi mengenai pola pembelian konsumen Amazon berdasarkan usia, pendapatan rumah tangga, gender, dan wilayah tempat tinggal.

Hasil analisis menunjukkan bahwa kategori ABIS_BOOK menempati peringkat pertama pada seluruh kelompok usia, kelompok gender yang ditampilkan dalam analisis kategori, serta lima segmen wilayah dan pendapatan yang dipilih. Meskipun demikian, terdapat perbedaan preferensi pada kategori produk berikutnya.

Kelompok dengan pendapatan lebih tinggi memiliki rata-rata pengeluaran dan frekuensi pembelian yang lebih tinggi. Berdasarkan kombinasi usia dan pendapatan, kelompok usia 45–54 tahun dengan pendapatan USD 150.000 atau lebih menempati peringkat pertama pada kedua metrik di antara segmen yang memenuhi syarat ranking.

Berdasarkan gender, kelompok perempuan memiliki rata-rata pengeluaran dan frekuensi pembelian tertinggi pada dataset yang dianalisis. Sementara itu, berdasarkan kombinasi wilayah dan pendapatan, Massachusetts dengan kelompok pendapatan USD 150.000 atau lebih memiliki rata-rata pengeluaran tertinggi di antara segmen yang memenuhi syarat ranking. Jumlah responden pada setiap segmen tetap perlu diperhatikan dalam memahami hasil tersebut.

Berdasarkan tren tahunan, aktivitas pembelian mengalami peningkatan dari tahun 2018 hingga 2021, kemudian mengalami penurunan pada tahun 2022. Perubahan tersebut menunjukkan pentingnya memperhatikan jumlah responden aktif, rata-rata pengeluaran, dan frekuensi pembelian dalam memahami perkembangan aktivitas pembelian.

Penggunaan Hadoop HDFS dan Apache Spark mendukung proses penyimpanan serta pengolahan data dalam jumlah besar. Hasil pengolahan tersebut kemudian disajikan melalui 16 grafik untuk membantu menjawab enam pertanyaan bisnis dan mempermudah pemahaman terhadap informasi yang diperoleh.

Hasil analisis dapat digunakan sebagai dasar pertimbangan dalam menentukan strategi pemasaran, personalisasi produk, segmentasi pelanggan, program loyalitas, dan pemantauan aktivitas pembelian.

Namun, rekomendasi yang dihasilkan tetap perlu mempertimbangkan keterbatasan dataset dan memerlukan evaluasi lebih lanjut sebelum diterapkan dalam pengambilan keputusan bisnis.




