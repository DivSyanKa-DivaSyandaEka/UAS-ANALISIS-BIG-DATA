# System Architecture

Arsitektur proyek Analisis Pola Pembelian Konsumen Amazon Berdasarkan Karakteristik Demografis Menggunakan Hadoop dan Apache Spark dibagi menjadi dua jalur: batch processing (komponen wajib) dan simulasi streaming serta penyimpanan NoSQL (komponen tambahan). Seluruh layanan dijalankan menggunakan Docker Compose.

## 1. Big Data Batch Processing Architecture

```mermaid
flowchart TD
    A["Harvard Dataverse<br/>Open e-commerce 1.0"]
    A --> B1["amazon-purchases.csv<br/>1,850,717 records"]
    A --> B2["survey.csv<br/>5,027 records"]
    A --> B3["fields.csv<br/>Data Dictionary"]

    subgraph LOCAL["Local Storage and Validation"]
        V["Dataset and Join Key Validation"]
        B1 --> V
        B2 --> V
        B3 -.-> V
    end
    V --> I["Data Ingestion"]

    subgraph DOCKER["Docker Environment - Batch Processing"]
        subgraph HADOOP["Apache Hadoop 3.4.2"]
            subgraph HDFS["Hadoop Distributed File System"]
                NN["NameNode"]
                DN["DataNode"]
                NN <--> DN
                PV1[("NameNode Volume")]
                PV2[("DataNode Volume")]
                NN --- PV1
                DN --- PV2
                RAW[("HDFS Raw Dataset")]
                DN --- RAW
            end
            subgraph YARN["YARN and MapReduce"]
                RM["ResourceManager"]
                NM["NodeManager"]
                RM --> NM
                MAP["Python Mapper"]
                SHUFFLE["Shuffle and Sort"]
                REDUCE["Python Reducer"]
                NM --> MAP
                MAP --> SHUFFLE --> REDUCE
            end
            RAW --> MAP
            REDUCE --> MRO[("HDFS MapReduce Output")]
        end

        subgraph SPARK["Apache Spark 3.5.9 - Implemented"]
            SM["Spark Master"]
            SW["Spark Worker"]
            SM --> SW
            EDA["Exploratory Data Analysis"]
            CLEAN["Data Cleaning and Feature Engineering"]
            JOIN["Data Integration and Validation"]
            SW -.-> EDA
            EDA --> CLEAN --> CPQ[("Clean Purchases and Survey Parquet")]
            CPQ --> JOIN
        end
        RAW --> EDA
        JOIN --> PQ[("HDFS Integrated Parquet<br/>1,810,793 records x 19 attributes")]
    end
    I --> RAW
    MRO --> EXPORT["Local MapReduce Results"]
    EXPORT --> TSV["category_count.tsv"]
    EXPORT --> TOP["top_10_categories.csv"]
    EDA --> EDAV["EDA Visualization HTML"]
    PQ --> LPQ[("Local Integrated Parquet<br/>Dataset for Member 3")]
    PQ -.-> SQL["Spark DataFrame and SQL<br/>Business Analytics - Next Stage"]
    SQL -.-> VIS["Business Visualization"]
    LPQ --> BONUS["Optional Streaming and Cassandra Pipeline"]
    TSV --> REPORT["Final Report"]
    TOP --> REPORT
    EDAV --> REPORT
    VIS -.-> REPORT
    BONUS --> REPORT
    REPORT --> PPT["Final Presentation"]

    classDef source fill:#F4E8D5,stroke:#B89B72,color:#333
    classDef storage fill:#DCE8F5,stroke:#7895B2,color:#333
    classDef processing fill:#DFEEE4,stroke:#659A83,color:#333
    classDef spark fill:#FCE8D5,stroke:#C99A65,color:#333
    classDef output fill:#EEE5F5,stroke:#A994BA,color:#333
    class A,B1,B2,B3 source
    class NN,DN,PV1,PV2,RAW,MRO,CPQ,PQ,LPQ storage
    class V,I,RM,NM,MAP,SHUFFLE,REDUCE processing
    class SM,SW,EDA,CLEAN,JOIN,SQL,VIS spark
    class EXPORT,TSV,TOP,EDAV,BONUS,REPORT,PPT output
```

Garis putus-putus menuju Business Analytics dan Business Visualization menunjukkan tahap lanjutan anggota 3, bukan klaim bahwa seluruh analisis bisnis sudah selesai. Garis dari Spark Worker ke EDA menggambarkan dukungan eksekusi Spark standalone.

## 2. Architecture Description — Batch Processing

### 2.1 Data Source

Dataset Open e-commerce 1.0 diperoleh dari Harvard Dataverse (DOI: [10.7910/DVN/YGLYDY](https://doi.org/10.7910/DVN/YGLYDY)). Dataset terdiri atas riwayat pembelian Amazon, survei demografis, dan dokumentasi atribut survei (`fields.csv`).

### 2.2 Data Validation and Ingestion

Dataset diperiksa berdasarkan ukuran file, jumlah record, struktur atribut, missing values, serta kecocokan join key. Data pembelian dan survei dimasukkan ke HDFS untuk pemrosesan.

### 2.3 Distributed Storage

HDFS menyimpan data melalui NameNode dan DataNode. Persistent volumes Docker mempertahankan metadata dan blok data. Lingkungan pengujian menggunakan satu DataNode dengan replication factor 1, sehingga tidak memberikan redundansi antarnode.

### 2.4 Hadoop MapReduce

Hadoop Streaming menjalankan mapper dan reducer berbasis Python melalui YARN. Hasil pengolahan berupa jumlah catatan pembelian berdasarkan kategori produk, disimpan di HDFS dan diekspor ke `category_count.tsv` serta `top_10_categories.csv`.

### 2.5 Apache Spark Processing

Apache Spark 3.5.9 telah digunakan dalam mode standalone untuk EDA, data cleaning, feature engineering, penggabungan data pembelian dan survei, serta validasi dan penyimpanan Parquet di HDFS. Join menggunakan `survey_response_id`.

Hasil pengolahan pada periode 2018–2022:

| Indikator | Hasil aktual |
| --- | ---: |
| Baris dataset gabungan | 1.810.793 |
| Jumlah atribut | 19 |
| Responden aktif | 5.026 |
| Record pembelian cocok dengan survei | 100% |
| Total quantity | 1.971.309 |
| Total purchase value (USD) | 43.125.629,76 |

Dataset gabungan disimpan di `hdfs://namenode:8020/user/hadoop/clean/data_gabungan` dan diekspor ke `data/processed/data_gabungan` pada penyimpanan lokal.

### 2.6 Business Analytics

Dataset gabungan menjadi masukan analisis bisnis oleh anggota 3 menggunakan Spark DataFrame dan Spark SQL. Analisis berfokus pada pola pembelian berdasarkan usia, pendapatan, gender, wilayah tempat tinggal, kategori produk, dan waktu. Tahap ini terpisah dari eksperimen streaming tambahan.

## 3. Optional Streaming and Cassandra Architecture

```mermaid
flowchart TD
    A[("Local Integrated Parquet<br/>1,810,793 records")]
    A --> B["Spark Local Mode<br/>Prepare 100,000 events"]
    B --> C[("JSON Lines<br/>events_prepared")]
    C --> M["Event Manifest<br/>Source Validation"]
    C --> P["Python Kafka Producer<br/>Add UTC Replay Timestamp"]
    subgraph K["Apache Kafka 3.9.1 - KRaft"]
        T["Topic: amazon-purchases"]
        T --> P0["Partition 0"]
        T --> P1["Partition 1"]
        T --> P2["Partition 2"]
        KV[("Kafka Persistent Volume")]
        T --- KV
    end
    P --> T
    P0 --> R["Spark Kafka Connector"]
    P1 --> R
    P2 --> R
    R --> V["Batch Read and Event Validation"]
    M -.-> V
    R --> S["Spark Structured Streaming 3.5.9<br/>Available Now"]
    S --> J["JSON Parsing and Field Validation"]
    J --> W["1-minute Window and Category Aggregation<br/>Complete Mode"]
    W --- CP[("Persistent Local Checkpoint")]
    W --> SN[("Micro-batch Parquet Snapshots")]
    SN --> F[("Final Window Results Parquet<br/>3,032 rows x 6 attributes")]
    M -.-> F
    F --> CC["Spark Cassandra Connector 3.5.1<br/>Batch Write and Read-back Validation"]
    subgraph CS["Apache Cassandra 5.0.9"]
        CT[("uas.ringkasan_per_menit")]
        CV[("Cassandra Persistent Volume")]
        CT --- CV
    end
    CC --> CT
    CT --> CC
    CT --> Q["CQL Queries<br/>Count, Totals, Category and Time Range"]
    CC --> IV["Row-level Integrity Validation"]
    Q --> O["Documentation and Report"]
    IV --> O

    classDef storage fill:#DCE8F5,stroke:#7895B2,color:#333
    classDef processing fill:#DFEEE4,stroke:#659A83,color:#333
    classDef spark fill:#FCE8D5,stroke:#C99A65,color:#333
    classDef output fill:#EEE5F5,stroke:#A994BA,color:#333
    class A,C,KV,CP,SN,F,CT,CV storage
    class M,P,T,P0,P1,P2,V,Q processing
    class B,R,S,J,W,CC spark
    class IV,O output
```

## 4. Architecture Description — Streaming and NoSQL

### 4.1 Event Preparation

Sebanyak 100.000 catatan pembelian dari dataset gabungan digunakan untuk simulasi. Event tidak dibuat dengan menggandakan record. Lima field awal adalah `event_id`, `order_date`, `category`, `quantity`, dan `purchase_value`. Producer menambahkan field keenam, `event_timestamp`, berupa waktu simulasi pengiriman UTC. `order_date` tetap menyimpan tanggal pembelian historis.

Event manifest mencatat jumlah event, jumlah ID unik, total quantity, dan total purchase value dari data sumber. Manifest ditambahkan setelah eksperimen awal untuk mengurangi nilai validasi hardcoded. File JSON manifest berada dalam folder `data/streaming` dan tidak disimpan di GitHub.

### 4.2 Apache Kafka

Kafka 3.9.1 berjalan sebagai broker/controller tunggal menggunakan KRaft. Producer mengirimkan event dalam format JSON Lines secara bertahap ke topic `amazon-purchases`, dengan tiga partition dan replication factor 1.

| Partition | Event aktual |
| --- | ---: |
| 0 | 33.799 |
| 1 | 33.416 |
| 2 | 32.785 |
| **Total** | **100.000** |

Jumlah pesan diperiksa melalui offset Kafka. Spark melakukan batch read terpisah untuk memvalidasi isi event, ID unik, field, dan total nilai pembelian.

### 4.3 Spark Structured Streaming

Spark menggunakan `readStream` untuk membaca topic Kafka, melakukan parsing JSON, dan mengagregasikan event berdasarkan kategori produk dan tumbling window satu menit. Trigger `Available Now` memproses backlog event yang sudah tersedia melalui beberapa micro-batch, kemudian berhenti otomatis. `maxOffsetsPerTrigger` diatur 20.000. Eksperimen menghasilkan enam micro-batch.

Output mode `complete` mempertahankan keseluruhan hasil agregasi. Setiap micro-batch menghasilkan snapshot Parquet kumulatif; hanya snapshot terakhir digunakan sebagai hasil akhir. Checkpoint disimpan secara persisten pada folder lokal yang di-mount ke container, bukan HDFS. Tidak digunakan watermark dalam replay terbatas ini agar seluruh window tetap tersedia.

Hasil eksperimen tanggal 10 Desember 2026 (UTC):

| Window | Jumlah kelompok kategori | Event | Quantity | Purchase value (USD) |
| --- | ---: | ---: | ---: | ---: |
| 08:51–08:52 | 1.508 | 50.000 | 53.855 | 1.166.517,48 |
| 08:52–08:53 | 1.524 | 50.000 | 54.296 | 1.206.230,91 |
| **Total** | **3.032** | **100.000** | **108.151** | **2.372.748,39** |

Terdapat 1.603 kategori berbeda secara keseluruhan, termasuk `Unknown`. Jumlah kelompok kategori per window bukan jumlah kategori unik lintas window. Window menggambarkan waktu replay, bukan perubahan penjualan Amazon secara real-time.

### 4.4 Apache Cassandra

Cassandra 5.0.9 digunakan sebagai penyimpanan NoSQL hasil agregasi. Spark membaca Parquet hasil akhir dan menulis 3.032 baris menggunakan Spark Cassandra Connector 3.5.1 dalam job batch terpisah. Kafka dapat dihentikan sebelum tahap ini untuk mengurangi penggunaan RAM. Cassandra bukan sink langsung dari query streaming pada implementasi ini.

| Komponen | Konfigurasi |
| --- | --- |
| Keyspace | `uas` |
| Table | `ringkasan_per_menit` |
| Partition key | `category` |
| Clustering column | `window_start` (ASC) |
| Replication strategy | NetworkTopologyStrategy |
| Data center | `datacenter1` |
| Replication factor | 1 |

Desain primary key `(category, window_start)` mendukung pencarian riwayat per kategori dan rentang waktu. Nilai pembelian menggunakan tipe `decimal`. Data dibaca kembali melalui Spark dan dibandingkan dengan Parquet menggunakan `exceptAll` pada kedua arah setelah penyeragaman tipe data. Hasil aktual: 3.032 baris, 0 invalid rows, 0 baris hilang, dan 0 baris berbeda/tambahan. Query CQL mengonfirmasi jumlah baris, total event, quantity, nilai pembelian, dan pencarian kategori/rentang waktu.

## 5. Deployment and Storage

| Layanan | Image | Compose profile | Penyimpanan persisten |
| --- | --- | --- | --- |
| NameNode | `apache/hadoop:3.4.2` | Default | `namenode_data` |
| DataNode | `apache/hadoop:3.4.2` | Default | `datanode_data` |
| ResourceManager | `apache/hadoop:3.4.2` | Default | — |
| NodeManager | `apache/hadoop:3.4.2` | Default | — |
| Spark Master | `spark:3.5.9-python3` | Default | Job melalui bind mount |
| Spark Worker | `spark:3.5.9-python3` | Default | Job melalui bind mount |
| Kafka | `apache/kafka:3.9.1` | `streaming` | `kafka_data` |
| Cassandra | `cassandra:5.0.9` | `nosql` | `cassandra_data` |

Batch wajib dijalankan dengan Spark standalone. Job tambahan menggunakan container Spark sementara dengan `local[2]` dan driver memory 768 MB. Kafka dan Cassandra dijalankan bergantian, bukan seluruh layanan sekaligus. Pendekatan ini dipilih untuk menyesuaikan keterbatasan RAM lingkungan demonstrasi. Kafka dan Cassandra masing-masing hanya memiliki satu node, sehingga tidak menunjukkan high availability.

| Data | Lokasi |
| --- | --- |
| HDFS raw | `/user/hadoop/raw` |
| HDFS MapReduce output | `/user/hadoop/output/category_count` |
| HDFS clean data | `/user/hadoop/clean` |
| HDFS integrated Parquet | `/user/hadoop/clean/data_gabungan` |
| Local integrated Parquet | `data/processed/data_gabungan` |
| Prepared events | `data/streaming/events_prepared` |
| Event manifest | `data/streaming/event_manifest.json` |
| Ivy cache | `data/streaming/ivy` |
| Streaming checkpoint | `data/streaming/checkpoint` |
| Micro-batch snapshots | `data/streaming/window_snapshots` |
| Final streaming Parquet | `data/streaming/window_results` |
| Cassandra data | `uas.ringkasan_per_menit` |

Path lokal `data/...` di atas relatif terhadap root proyek pada host. Pada job Spark tambahan, folder tersebut di-mount menjadi `/data` di container. Dataset, checkpoint, cache, dan output lokal tidak diunggah ke GitHub.

## 6. Implementation Status and Final Deliverables

| Komponen | Status |
| --- | --- |
| HDFS ingestion dan Hadoop MapReduce | Berhasil diuji |
| Spark standalone, EDA, cleaning, feature engineering, join | Berhasil diuji |
| Penyimpanan dan ekspor dataset gabungan | Berhasil diuji |
| Kafka producer/consumer dan validasi 100.000 event | Berhasil diuji |
| Structured Streaming dan window aggregation | Berhasil diuji |
| Cassandra write, read-back, dan CQL | Berhasil diuji |
| Penyesuaian manifest untuk reproducibility | Manifest sesuai; syntax Python lolos; eksekusi end-to-end versi revisi belum diuji ulang |
| Business analytics anggota 3 dan final deliverables kelompok | Tahap lanjutan |

Hasil pengolahan, konfigurasi, kode, dan dokumentasi digunakan untuk repository GitHub, laporan, dan presentasi akhir. Panduan dan bukti pengujian tambahan tersedia pada [Streaming and Cassandra](streaming_and_cassandra.md). Detail batch tersedia pada [Spark Processing](spark_processing.md), [Data Quality Report](data_quality_report.md), [Data Dictionary](data_dictionary.md), dan [Panduan Anggota 3](panduan_anggota_3.md) di repository GitHub.

Pengujian ulang dari awal memerlukan lingkungan eksperimen bersih atau terpisah, termasuk topic, checkpoint, snapshot, output, dan tabel Cassandra. Jangan menghapus volume atau hasil eksperimen yang telah tervalidasi hanya untuk menjalankan ulang demonstrasi. Angka window dan jumlah baris agregasi merupakan hasil eksperimen aktual, bukan target tetap pada semua eksekusi berikutnya.
