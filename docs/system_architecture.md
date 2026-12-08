# System Architecture

## Big Data Processing Architecture

```mermaid
flowchart TD

    A["Harvard Dataverse<br/>Open e-commerce 1.0"]

    A --> B1["amazon-purchases.csv<br/>1,850,717 records"]
    A --> B2["survey.csv<br/>5,027 records"]
    A --> B3["fields.csv<br/>Data Dictionary"]

    subgraph LOCAL["Local Storage and Validation"]
        B1
        B2
        B3
        V["Dataset and Join Key Validation"]
        B1 --> V
        B2 --> V
    end

    V --> I["Data Ingestion"]

    subgraph DOCKER["Docker Environment"]

        subgraph HADOOP["Apache Hadoop 3.4.2"]

            subgraph HDFS["Hadoop Distributed File System"]
                NN["NameNode"]
                DN["DataNode"]
                NN <--> DN
                PV1[("NameNode Volume")]
                PV2[("DataNode Volume")]
                NN --- PV1
                DN --- PV2
            end

            RAW[("HDFS Raw Dataset")]

            DN --- RAW

            subgraph YARN["YARN and MapReduce"]
                RM["ResourceManager"]
                NM["NodeManager"]
                RM --> NM
                MAP["Python Mapper"]
                SHUFFLE["Shuffle and Sort"]
                REDUCE["Python Reducer"]
                NM --> MAP
                MAP --> SHUFFLE
                SHUFFLE --> REDUCE
            end

            RAW --> MAP

            REDUCE --> MRO[("HDFS MapReduce Output")]

        end

        subgraph SPARK["Apache Spark - Planned"]
            SM["Spark Master"]
            SW["Spark Worker"]
            SM --> SW
            CLEAN["Data Cleaning"]
            JOIN["Data Joining"]
            TRANS["Data Transformation"]
            SW --> CLEAN
            CLEAN --> JOIN
            JOIN --> TRANS
        end

        RAW --> CLEAN

        TRANS --> PQ[("Cleaned Parquet in HDFS")]

    end

    I --> RAW

    MRO --> EXPORT["Local MapReduce Results"]
    EXPORT --> TSV["category_count.tsv"]
    EXPORT --> TOP["top_10_categories.csv"]

    PQ --> SQL["Spark SQL and Business Analytics"]
    SQL --> VIS["Data Visualization"]

    TSV --> REPORT["Final Report"]
    TOP --> REPORT
    VIS --> REPORT

    REPORT --> PPT["Final Presentation"]

    classDef source fill:#F4E8D5,stroke:#B89B72,color:#333
    classDef storage fill:#DCE8F5,stroke:#7895B2,color:#333
    classDef processing fill:#DFEEE4,stroke:#659A83,color:#333
    classDef spark fill:#FCE8D5,stroke:#C99A65,color:#333
    classDef output fill:#EEE5F5,stroke:#A994BA,color:#333

    class A,B1,B2,B3 source
    class NN,DN,PV1,PV2,RAW,MRO,PQ storage
    class V,I,RM,NM,MAP,SHUFFLE,REDUCE processing
    class SM,SW,CLEAN,JOIN,TRANS,SQL,VIS spark
    class EXPORT,TSV,TOP,REPORT,PPT output
```

## Architecture Description

Arsitektur sistem dirancang menggunakan pendekatan end-to-end big data processing dengan Docker sebagai lingkungan deployment.

### 1. Data Source

Dataset Open e-commerce 1.0 diperoleh dari Harvard Dataverse dan terdiri atas data riwayat pembelian Amazon, data survei demografis, dan dokumentasi atribut survei.

### 2. Data Validation and Ingestion

Dataset diperiksa berdasarkan ukuran file, jumlah record, struktur atribut, missing values, serta kecocokan join key sebelum dimasukkan ke HDFS.

### 3. Distributed Storage

HDFS digunakan sebagai penyimpanan data terdistribusi melalui NameNode dan DataNode. Docker persistent volumes digunakan untuk mempertahankan metadata dan blok data.

### 4. Hadoop MapReduce

Hadoop Streaming digunakan untuk menjalankan mapper dan reducer berbasis Python melalui YARN. Pengolahan menghasilkan jumlah catatan pembelian berdasarkan kategori produk.

### 5. Apache Spark Processing

Apache Spark direncanakan untuk melakukan data cleaning, penggabungan dataset pembelian dan survei, transformasi atribut, serta penyimpanan data dalam format Parquet.

### 6. Business Analytics

Dataset hasil pengolahan Spark digunakan untuk menjawab pertanyaan bisnis mengenai pola pembelian konsumen berdasarkan karakteristik demografis.

### 7. Final Deliverables

Hasil pengolahan, kode program, konfigurasi, dan dokumentasi disimpan dalam repository GitHub serta digunakan untuk penyusunan laporan dan presentasi akhir.
