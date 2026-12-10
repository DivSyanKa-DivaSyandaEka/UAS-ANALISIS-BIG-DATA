-- 1. MEMBUAT KEYSPACE

CREATE KEYSPACE IF NOT EXISTS uas
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 1
}
AND durable_writes = true;


-- 2. MEMBUAT TABEL HASIL STREAMING

CREATE TABLE IF NOT EXISTS uas.ringkasan_per_menit (
    category text,
    window_start timestamp,
    window_end timestamp,
    event_count bigint,
    total_quantity bigint,
    total_purchase_value decimal,
    PRIMARY KEY ((category), window_start)
)
WITH CLUSTERING ORDER BY (window_start ASC);


-- 3. VALIDASI KEYSPACE DAN TABEL

DESCRIBE KEYSPACE uas;

DESCRIBE TABLE uas.ringkasan_per_menit;