# Implementasi Apache Kafka, Spark Structured Streaming, dan Apache Cassandra

## 1. Tujuan

Implementasi ini merupakan pengembangan tambahan proyek Analisis Pola Pembelian Konsumen Amazon Berdasarkan Karakteristik Demografis Menggunakan Hadoop dan Apache Spark. Pengolahan batch tetap menjadi pipeline utama untuk analisis demografis. Pipeline streaming digunakan untuk menunjukkan kemampuan pemrosesan event pembelian melalui Kafka, agregasi berbasis waktu menggunakan Spark Structured Streaming, serta penyimpanan hasil agregasi pada Cassandra.

Pertanyaan analisis tambahan: **Bagaimana jumlah catatan pembelian, jumlah barang, dan nilai pembelian berdasarkan kategori produk berubah pada setiap jendela waktu simulasi streaming?**

## 2. Arsitektur dan lingkungan

```mermaid
flowchart TD
    A["Dataset gabungan Parquet: 1.810.793 baris"] --> B["Persiapan 100.000 event JSON Lines"]
    B --> M["Event manifest"]
    B --> P["Python Kafka producer"]
    P --> K["Kafka: amazon-purchases, 3 partition"]
    K --> V["Spark: validasi event"]
    K --> S["Spark Structured Streaming"]
    M -. indikator validasi .-> V
    M -. indikator validasi .-> S
    S --> W["Window aggregation: 1 menit per kategori"]
    S --> C["Checkpoint persisten"]
    W --> Q["Snapshot Parquet per micro-batch"]
    Q --> F["Parquet hasil akhir"]
    F --> D["Spark Cassandra Connector"]
    M -. indikator validasi .-> D
    D --> T["Cassandra: uas.ringkasan_per_menit"]
    T --> R["Validasi pembacaan ulang dan CQL"]
```

| Komponen | Konfigurasi |
|---|---|
| Docker | Docker Compose, profil `streaming` dan `nosql` |
| Apache Kafka | `apache/kafka:3.9.1`, satu broker KRaft |
| Apache Spark | `spark:3.5.9-python3`, mode `local[2]`, driver memory 768 MB |
| Spark Kafka Connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9` |
| Apache Cassandra | `cassandra:5.0.9`, satu node, datacenter1, rack1 |
| Spark Cassandra Connector | `com.datastax.spark:spark-cassandra-connector_2.12:3.5.1` |
| Python producer dan manifest | Python 3.10.11 pada lingkungan pengujian Windows |
| Zona waktu | UTC |

Pengujian dilakukan secara bertahap karena keterbatasan RAM. Hadoop dan Spark standalone dihentikan saat bonus diproses. Kafka dan Spark berjalan bersamaan saat pemrosesan streaming; setelah hasil Parquet tersedia, Kafka dihentikan dan Cassandra dijalankan bersama Spark untuk penyimpanan. Cassandra bukan sink langsung dari query streaming pada implementasi ini. Profil Docker Compose menjaga enam layanan batch utama tetap menjadi layanan default.

## 3. Persiapan data event

Sumber: `data/processed/data_gabungan`, hasil ekspor Parquet dari HDFS `/user/hadoop/clean/data_gabungan`. Dataset gabungan memiliki 1.810.793 baris dan 19 atribut untuk periode 2018–2022. Program mengambil 100.000 catatan pembelian dari dataset tersebut tanpa memperbanyak baris secara sintetis. Pemilihan menggunakan sampling dengan seed dan pembatasan jumlah baris untuk kebutuhan demonstrasi, bukan sampel yang dijamin representatif secara statistik.

| Atribut event | Tipe data logis | Keterangan |
|---|---|---|
| `event_id` | string | ID unik yang dibentuk untuk setiap event |
| `order_date` | date | Tanggal pembelian historis (diserialisasi sebagai string dalam JSON) |
| `category` | string | Kategori produk; `Unknown` dipertahankan |
| `quantity` | integer | Jumlah barang |
| `purchase_value` | decimal(23,2) | Nilai pembelian dalam USD |
| `event_timestamp` | timestamp | Waktu UTC saat producer mengirim event simulasi |

Lima atribut pertama disimpan sebagai JSON Lines pada `data/streaming/events_prepared`. Atribut `event_timestamp` ditambahkan saat pengiriman Kafka. ID event bukan ID pesanan Amazon. Data streaming tidak menyertakan ID responden maupun atribut demografis.

Hasil validasi sumber pada eksperimen 10 Desember 2026:

| Indikator | Hasil |
|---|---:|
| Event | 100.000 |
| ID event unik | 100.000 |
| Event tidak valid | 0 |
| Total quantity | 108.151 |
| Total purchase value | USD 2.372.748,39 |

File `data/streaming/event_manifest.json` menyimpan jumlah event, jumlah ID unik, total quantity, dan total purchase value sebagai acuan validasi. Manifest dihitung dari JSON Lines aktual menggunakan Python dan `Decimal`, sehingga angka validasi tidak perlu ditulis tetap pada program Spark.

## 4. Implementasi Kafka

Kafka menggunakan topic `amazon-purchases` dengan 3 partition dan replication factor 1. Topic `amazon-test` digunakan untuk pengujian awal producer dan consumer. Data Kafka disimpan pada volume `kafka_data`.

Producer membaca data JSON Lines, menambahkan timestamp UTC, lalu mengirim 10 batch dengan masing-masing 10.000 event. Jeda pengiriman antarbatches adalah 10 detik. Producer memeriksa bahwa topic kosong sebelum pengiriman dan membandingkan selisih end offset dengan jumlah event setelah pengiriman.

| Partition | End offset awal | End offset akhir |
|---|---:|---:|
| 0 | 0 | 33.799 |
| 1 | 0 | 33.416 |
| 2 | 0 | 32.785 |
| **Total** | **0** | **100.000** |

Durasi pengiriman tercatat 100,05 detik. Spark kemudian membaca topic dalam mode batch untuk memvalidasi payload: 100.000 event, 100.000 ID unik, tidak ada event tidak valid, total quantity 108.151, dan total nilai USD 2.372.748,39. Semua indikator sesuai dengan data sebelum pengiriman.

## 5. Spark Structured Streaming

Spark menggunakan `readStream` dengan sumber Kafka dan `startingOffsets=earliest` pada query baru. Payload JSON diubah menjadi DataFrame dengan schema eksplisit. Event dengan atribut wajib tidak valid tidak dimasukkan ke agregasi; jumlah hasil akhir dibandingkan dengan manifest agar kehilangan event pada eksperimen dapat terdeteksi.

| Parameter | Nilai |
|---|---|
| Trigger | `availableNow=True` |
| `maxOffsetsPerTrigger` | 20.000 |
| Window | Tumbling window 1 menit pada `event_timestamp` |
| Pengelompokan | Window dan kategori produk |
| Output mode | `complete` |
| Sink | `foreachBatch` ke snapshot Parquet |
| Checkpoint | `/data/streaming/checkpoint` |
| Snapshot | `/data/streaming/window_snapshots/batch_<id>` |
| Output akhir | `/data/streaming/window_results` |

Trigger Available Now memproses backlog yang tersedia melalui beberapa micro-batch dan berhenti setelah selesai. Complete mode menghasilkan seluruh agregasi kumulatif setiap micro-batch. Hanya snapshot terakhir digunakan sebagai hasil akhir, bukan gabungan seluruh snapshot, untuk menghindari penghitungan berulang. Checkpoint disimpan pada folder lokal yang di-mount agar tetap ada setelah container Spark sementara dihapus.

Watermark tidak digunakan karena eksperimen terbatas pada 100.000 event dan perlu mempertahankan seluruh window. Pendekatan ini tidak ditujukan untuk streaming kontinu tanpa batas karena state agregasi dapat terus bertambah.

### 5.1. Hasil micro-batch

| Micro-batch | Input event |
|---|---:|
| 0 | 19.998 |
| 1 | 19.999 |
| 2 | 19.998 |
| 3 | 19.999 |
| 4 | 19.998 |
| 5 | 8 |
| **Total** | **100.000** |

### 5.2. Hasil window aggregation

Tanggal simulasi: 10 Desember 2026. Timestamp pengiriman minimum 08:51:09.718 UTC dan maksimum 08:52:45.915 UTC.

| Window (UTC) | Kelompok kategori | Event | Quantity | Purchase value (USD) |
|---|---:|---:|---:|---:|
| 08:51–08:52 | 1.508 | 50.000 | 53.855 | 1.166.517,48 |
| 08:52–08:53 | 1.524 | 50.000 | 54.296 | 1.206.230,91 |
| **Total** | **3.032** | **100.000** | **108.151** | **2.372.748,39** |

Hasil akhir terdiri atas 3.032 baris agregasi, 2 window, dan 1.603 kategori unik termasuk `Unknown`. Jumlah kelompok kategori pada kedua window dijumlahkan menjadi jumlah baris, bukan jumlah kategori unik. Semua indikator jumlah event, quantity, dan nilai pembelian sesuai dengan data sumber.

Window kedua memiliki nilai pembelian lebih besar sekitar 3,40% dibanding window pertama, dengan jumlah event yang sama. Perbedaan tersebut menggambarkan komposisi event pada dua jendela waktu replay, bukan pertumbuhan penjualan Amazon pada waktu sebenarnya. Tanggal pembelian asli disimpan secara terpisah pada `order_date`.

## 6. Implementasi Cassandra

Cassandra dijalankan sebagai satu node pada cluster `uas-cluster`, dengan volume `cassandra_data`. Saat pengujian, `nodetool status` menunjukkan `UN` (Up/Normal) dan koneksi CQL berhasil. Konfigurasi replication factor 1 sesuai untuk demonstrasi satu node dan tidak menyediakan redundansi antarnode.

Keyspace `uas` menggunakan `NetworkTopologyStrategy` dengan `datacenter1: 1`. Tabel `ringkasan_per_menit` dirancang untuk pencarian hasil agregasi menurut kategori dan rentang waktu.

| Kolom | Tipe Cassandra | Peran |
|---|---|---|
| `category` | text | Partition key |
| `window_start` | timestamp | Clustering key (ASC) |
| `window_end` | timestamp | Kolom reguler |
| `event_count` | bigint | Kolom reguler |
| `total_quantity` | bigint | Kolom reguler |
| `total_purchase_value` | decimal | Kolom reguler |

Primary key: `PRIMARY KEY ((category), window_start)`. Seluruh hasil kategori yang sama berada dalam satu partisi logis dan diurutkan berdasarkan waktu awal window. Tipe decimal mempertahankan ketelitian nilai pembelian. Penulisan pada primary key yang sama bersifat upsert.

Spark membaca Parquet hasil streaming, memvalidasi data, menuliskan hasil melalui Spark Cassandra Connector, membaca kembali tabel, lalu membandingkan seluruh baris menggunakan `exceptAll` dalam kedua arah setelah penyeragaman tipe data.

| Indikator | Parquet | Cassandra |
|---|---:|---:|
| Jumlah baris | 3.032 | 3.032 |
| Primary key unik | 3.032 | 3.032 |
| Window | 2 | 2 |
| Kategori unik | 1.603 | 1.603 |
| Event | 100.000 | 100.000 |
| Quantity | 108.151 | 108.151 |
| Purchase value (USD) | 2.372.748,39 | 2.372.748,39 |
| Baris tidak valid | 0 | 0 |

Baris tidak ditemukan: 0. Baris berbeda atau tambahan: 0. Operasi koneksi, penulisan, pembacaan ulang, dan validasi seluruh baris berhasil.

## 7. Pengujian CQL

Pengujian dilakukan langsung dari `cqlsh`, tanpa Spark. Query mencakup jumlah baris, total nilai, pencarian kategori, filter rentang waktu, dan agregasi kategori tertentu.

Contoh:

```sql
SELECT * FROM uas.ringkasan_per_menit
WHERE category = 'ABIS_BOOK'
ORDER BY window_start ASC;
```

| Window (UTC) | Event | Quantity | Purchase value (USD) |
|---|---:|---:|---:|
| 08:51–08:52 | 2.210 | 2.294 | 33.621,97 |
| 08:52–08:53 | 2.449 | 2.505 | 36.729,78 |
| **Total** | **4.659** | **4.799** | **70.351,75** |

Query dengan kategori `ABIS_BOOK` dan rentang 08:51–08:52 UTC menghasilkan satu baris sesuai window pertama. Query agregasi seluruh tabel menghasilkan 3.032 baris, 100.000 event, 108.151 quantity, dan nilai USD 2.372.748,39. Peringatan `Aggregation query used without partition key` muncul pada query agregasi seluruh tabel; query tetap berhasil. Pemindaian tersebut hanya digunakan untuk validasi dataset kecil, bukan pola akses yang disarankan untuk beban produksi.

## 8. File program

| File | Fungsi |
|---|---|
| `jobs/04_prepare_streaming_events.py` | Menyiapkan dan memvalidasi 100.000 event JSON Lines |
| `jobs/04b_create_event_manifest.py` | Membuat acuan validasi dari event sumber |
| `jobs/05_kafka_producer.py` | Mengirim event secara bertahap ke Kafka |
| `jobs/06_validate_kafka_events.py` | Membaca Kafka dan memvalidasi payload |
| `jobs/07_structured_streaming.py` | Agregasi streaming, checkpoint, snapshot dan output akhir |
| `jobs/08_create_cassandra_schema.cql` | Membuat keyspace dan tabel |
| `jobs/09_save_to_cassandra.py` | Menulis ke Cassandra dan memvalidasi pembacaan ulang |
| `jobs/10_validate_cassandra.cql` | Pengujian CQL |

## 9. Panduan menjalankan pipeline

Perintah berikut ditulis untuk PowerShell dari root proyek. Pastikan Docker Desktop aktif, Python tersedia (`py --version`), dataset gabungan Parquet sudah diekspor ke `data/processed/data_gabungan`, dan koneksi internet tersedia untuk pengunduhan image serta paket Maven pertama kali. Jangan memulai semua layanan sekaligus pada laptop dengan RAM terbatas.

**Eksperimen baru:** gunakan salinan folder proyek yang terpisah, data streaming yang belum terbentuk, dan nama Compose project yang berbeda jika ingin mempertahankan eksperimen lama. Contoh menetapkan `$env:COMPOSE_PROJECT_NAME = 'uasabd-replay'` pada sesi PowerShell yang sama sebelum menjalankan perintah di bawah (hanya dari salinan terpisah). Pastikan folder `data/streaming` pada salinan baru belum berisi checkpoint, output, maupun manifest lama; salin hanya dataset gabungan yang diperlukan. Jangan menghapus volume atau checkpoint eksperimen yang sudah berhasil. Producer menolak topic yang sudah berisi pesan. Cassandra memerlukan tabel tujuan yang kosong/terpisah untuk eksperimen baru karena hasil window dapat berubah.

### 9.1. Persiapan event dan manifest

```powershell
$dataPath = (Resolve-Path ".\data").Path
New-Item -ItemType Directory -Force -Path ".\data\streaming\ivy"

docker compose run --rm --no-deps `
  -v "${dataPath}:/data" `
  spark-master /opt/spark/bin/spark-submit `
  --master "local[2]" --driver-memory 768m `
  --conf spark.ui.enabled=false `
  /opt/jobs/04_prepare_streaming_events.py

py .\jobs\04b_create_event_manifest.py
Get-Content .\data\streaming\event_manifest.json
```

### 9.2. Menjalankan Kafka dan producer

```powershell
docker compose up -d kafka
docker compose exec -T -e KAFKA_HEAP_OPTS="-Xms32m -Xmx128m" kafka `
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --create --if-not-exists --topic amazon-purchases `
  --partitions 3 --replication-factor 1

docker compose exec -T -e KAFKA_HEAP_OPTS="-Xms32m -Xmx128m" kafka `
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --describe --topic amazon-purchases

py .\jobs\05_kafka_producer.py
```

Jalankan perintah topic setelah broker siap. Producer hanya dijalankan sekali untuk setiap topic kosong. Jika gagal setelah sebagian pesan dikirim, periksa offset dan gunakan lingkungan eksperimen baru bila diperlukan; jangan langsung mengulang producer.

### 9.3. Validasi Kafka dan Structured Streaming

```powershell
docker compose run --rm --no-deps `
  -v "${dataPath}:/data" `
  spark-master /opt/spark/bin/spark-submit `
  --master "local[2]" --driver-memory 768m `
  --conf spark.ui.enabled=false `
  --conf spark.jars.ivy=/data/streaming/ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 `
  /opt/jobs/06_validate_kafka_events.py

docker compose run --rm --no-deps `
  -v "${dataPath}:/data" `
  spark-master /opt/spark/bin/spark-submit `
  --master "local[2]" --driver-memory 768m `
  --conf spark.ui.enabled=false `
  --conf spark.jars.ivy=/data/streaming/ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 `
  /opt/jobs/07_structured_streaming.py

Get-ChildItem .\data\streaming\window_results
```

Pastikan masing-masing job berstatus `SUCCESS` sebelum melanjutkan. Hasil baru dapat memiliki jumlah window, kelompok kategori, dan nilai yang berbeda dari eksperimen terdokumentasi. Checkpoint digunakan untuk melanjutkan query yang sama, bukan untuk mengulang event dari awal.

### 9.4. Menjalankan Cassandra dan membuat schema

```powershell
docker compose stop kafka
docker compose up -d cassandra
docker compose exec cassandra nodetool status
docker compose exec cassandra cqlsh -e "SELECT cluster_name, release_version, data_center FROM system.local;"
```

Lanjutkan apabila node sudah berstatus `UN` dan query CQL berhasil. Jika belum, periksa `docker compose logs --tail=20 cassandra` dan ulangi pemeriksaan kesiapan.

```powershell
docker compose cp ./jobs/08_create_cassandra_schema.cql cassandra:/tmp/08_create_cassandra_schema.cql
docker compose exec cassandra cqlsh -f /tmp/08_create_cassandra_schema.cql
```

### 9.5. Penyimpanan dan validasi Cassandra

```powershell
docker compose run --rm --no-deps `
  -v "${dataPath}:/data" `
  spark-master /opt/spark/bin/spark-submit `
  --master "local[2]" --driver-memory 768m `
  --conf spark.ui.enabled=false `
  --conf spark.jars.ivy=/data/streaming/ivy `
  --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 `
  /opt/jobs/09_save_to_cassandra.py
```

Sesuaikan rentang waktu tetap pada query keempat `10_validate_cassandra.cql` dengan window aktual hasil eksperimen baru. Apabila kategori contoh tidak ditemukan, pilih kategori yang ada pada hasil agregasi. Untuk menguji ulang eksperimen terdokumentasi, timestamp tidak perlu diubah.

```powershell
docker compose cp ./jobs/10_validate_cassandra.cql cassandra:/tmp/10_validate_cassandra.cql
docker compose exec cassandra cqlsh -f /tmp/10_validate_cassandra.cql
docker compose stop cassandra
```

Perintah `stop` mempertahankan persistent volume. Jangan menggunakan `docker compose down -v` untuk lingkungan yang datanya masih diperlukan.

## 10. Bukti pengujian

Seluruh bukti berikut berada di `docs/screenshots/`.

| File screenshot | Keterangan |
|---|---|
| `51_kafka_compose_configuration.png` | Konfigurasi layanan Kafka |
| `52_kafka_docker_image.png` | Image Kafka |
| `53_kafka_container_running.png` | Container Kafka aktif |
| `54_kafka_topic_validation.png` | Topic dan partition |
| `55_kafka_producer_consumer_test.png` | Pengujian producer dan consumer |
| `56_streaming_event_preparation.png` | Persiapan event sumber |
| `57_kafka_event_production.png` | Pengiriman 100.000 event |
| `58_spark_kafka_validation.png` | Validasi payload Kafka melalui Spark |
| `59a_streaming_window_aggregation.png` | Micro-batch dan hasil window |
| `59b_streaming_result_validation.png` | Validasi dan penyimpanan hasil streaming |
| `60_cassandra_docker_image.png` | Image Cassandra |
| `61_cassandra_cluster_validation.png` | Status node UN dan koneksi CQL |
| `62_cassandra_table_schema.png` | Struktur keyspace dan tabel |
| `63a_spark_cassandra_integration.png` | Penulisan dan pembacaan Cassandra |
| `63b_cassandra_data_integrity.png` | Perbandingan seluruh baris |
| `64a_cassandra_query_validation.png` | Validasi jumlah dan total melalui CQL |
| `64b_cassandra_category_query.png` | Query kategori dan waktu |

Screenshot 49a–49g dan 50 mendokumentasikan persiapan sumber daya dan backup konfigurasi sebelum pengembangan bonus. Screenshot 45–48 mendokumentasikan penggabungan pekerjaan batch ke GitHub. Periksa isi screenshot sebelum publikasi agar informasi yang tidak perlu atau sensitif tidak ikut diunggah.

## 11. Batasan dan status reproduksibilitas

- Pipeline merupakan simulasi replay data historis, bukan akses ke transaksi Amazon secara langsung. Window memakai waktu pengiriman, bukan waktu pembelian asli.
- Dataset streaming adalah subset untuk demonstrasi dan tidak dijamin mewakili seluruh konsumen Amazon. Hasil tidak menggantikan analisis bisnis demografis pada dataset gabungan penuh.
- Kafka dan Cassandra masing-masing menggunakan satu node dengan replication factor 1. Pengujian tidak membuktikan fault tolerance antarnode atau kapasitas produksi.
- Spark untuk tahap bonus menggunakan local mode dan checkpoint lokal persisten; pipeline utama batch tetap menggunakan HDFS dan Spark standalone. Penyimpanan Cassandra dilakukan dari Parquet hasil streaming, bukan sink streaming langsung.
- Pengujian lengkap dilakukan pada 10 Desember 2026 sebelum revisi manifest. Setelah revisi, manifest telah berhasil dibuat dengan indikator yang sama dan empat program Python telah lolos `py_compile`. Eksekusi ulang end-to-end setelah revisi tersebut belum dilakukan; pemeriksaan syntax tidak menggantikan pengujian runtime.
- Nilai hasil, waktu window, dan jumlah kelompok dapat berbeda pada replay baru. Query contoh CQL dengan tanggal tetap perlu disesuaikan. Gunakan lingkungan eksperimen yang terpisah apabila ingin mempertahankan hasil lama.
- Dataset, file JSON Lines, manifest, cache Ivy, checkpoint, dan Parquet berada di folder `data/` yang diabaikan Git. Repository menyimpan program, konfigurasi, dokumentasi, dan bukti pengujian, bukan data pembelian mentah atau ID responden.

## 12. Kesimpulan

Pengujian berhasil mengirim dan memproses 100.000 event melalui Kafka dan Spark Structured Streaming dalam enam micro-batch. Hasil agregasi menghasilkan 3.032 baris pada dua window satu menit dengan 1.603 kategori unik. Seluruh hasil tersebut berhasil disimpan ke Cassandra dan dapat diakses melalui CQL. Jumlah event, quantity, nilai pembelian, dan isi baris hasil agregasi tetap konsisten pada proses penyimpanan dan pembacaan kembali. Implementasi menunjukkan alur pemrosesan streaming dan penyimpanan NoSQL yang terintegrasi secara bertahap dengan kebutuhan sumber daya yang disesuaikan untuk lingkungan akademik.
