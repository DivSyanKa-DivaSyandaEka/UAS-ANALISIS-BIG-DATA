-- 1. VALIDASI JUMLAH DATA

SELECT COUNT(*) AS total_rows
FROM uas.ringkasan_per_menit;



-- 2. VALIDASI TOTAL HASIL STREAMING

SELECT
    SUM(event_count) AS total_events,
    SUM(total_quantity) AS total_quantity,
    SUM(total_purchase_value) AS total_value
FROM uas.ringkasan_per_menit;



-- 3. QUERY BERDASARKAN KATEGORI PRODUK

SELECT *
FROM uas.ringkasan_per_menit
WHERE category = 'ABIS_BOOK'
ORDER BY window_start ASC;


-- Rentang waktu berikut merupakan waktu simulasi
-- pada eksperimen tanggal 10 Desember 2026.
-- Sesuaikan rentang waktu dengan hasil window
-- aggregation apabila melakukan eksperimen baru.
-- 4. QUERY KATEGORI DAN RENTANG WAKTU

SELECT
    category,
    window_start,
    window_end,
    event_count,
    total_quantity,
    total_purchase_value
FROM uas.ringkasan_per_menit
WHERE category = 'ABIS_BOOK'
AND window_start >= '2026-12-10 08:51:00+0000'
AND window_start < '2026-12-10 08:52:00+0000';



-- 5. RINGKASAN PEMBELIAN KATEGORI BUKU

SELECT
    SUM(event_count) AS total_events,
    SUM(total_quantity) AS total_quantity,
    SUM(total_purchase_value) AS total_value
FROM uas.ringkasan_per_menit
WHERE category = 'ABIS_BOOK';