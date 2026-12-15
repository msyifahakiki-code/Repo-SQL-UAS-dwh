-- ============================================================================
-- PROYEK UAS DATA WAREHOUSE: thelook_ecommerce di BigQuery (Sandbox)
-- Berisi seluruh kode yang sudah dijalankan, urut dari Tahap 1 sampai 7.
-- Jalankan BLOK DEMI BLOK (blok teks lalu klik Run), bukan seluruh berkas sekaligus.
-- Nama dataset ditulis tanpa project, jadi memakai project yang sedang aktif.
-- ============================================================================


-- ============================================================================
-- TAHAP 1: DATASET MEDALLION DAN LAPISAN BRONZE (Materi 11)
-- Lokasi dataset harus US, sama dengan dataset publik thelook_ecommerce.
-- ============================================================================
CREATE SCHEMA IF NOT EXISTS `bronze` OPTIONS (location = 'US');
CREATE SCHEMA IF NOT EXISTS `silver` OPTIONS (location = 'US');
CREATE SCHEMA IF NOT EXISTS `gold`   OPTIONS (location = 'US');

-- Bronze: salinan mentah + kolom ingested_at (versi data untuk proses CDC)
CREATE OR REPLACE TABLE `bronze.orders` AS
SELECT *, CURRENT_TIMESTAMP() AS ingested_at
FROM `bigquery-public-data.thelook_ecommerce.orders`;

CREATE OR REPLACE TABLE `bronze.order_items` AS
SELECT *, CURRENT_TIMESTAMP() AS ingested_at
FROM `bigquery-public-data.thelook_ecommerce.order_items`;

CREATE OR REPLACE TABLE `bronze.users` AS
SELECT *, CURRENT_TIMESTAMP() AS ingested_at
FROM `bigquery-public-data.thelook_ecommerce.users`;

CREATE OR REPLACE TABLE `bronze.products` AS
SELECT *, CURRENT_TIMESTAMP() AS ingested_at
FROM `bigquery-public-data.thelook_ecommerce.products`;

-- Validasi: jumlah baris per tabel
-- Hasil: orders 124439, order_items 180645, users 100000, products 29120
SELECT 'orders' AS tabel, COUNT(*) AS jumlah_baris FROM `bronze.orders`
UNION ALL SELECT 'order_items', COUNT(*) FROM `bronze.order_items`
UNION ALL SELECT 'users', COUNT(*) FROM `bronze.users`
UNION ALL SELECT 'products', COUNT(*) FROM `bronze.products`;

-- Rentang tanggal pesanan: 2019-01-13 sampai 2026-12-06
SELECT MIN(created_at) AS tanggal_awal, MAX(created_at) AS tanggal_akhir
FROM `bronze.orders`;


-- ============================================================================
-- TAHAP 2: LAPISAN SILVER (Materi 11 dan 10)
-- CATATAN SANDBOX: partisi berbasis TANGGAL otomatis dihapus setelah 60 hari
-- (percobaan pertama dengan PARTITION BY order_date hanya menyisakan 22310 baris).
-- Karena itu dipakai partisi integer range pada kolom order_ym (tahun+bulan,
-- contoh 202611), yang tidak terkena batas tersebut.
-- ============================================================================

-- Hapus tabel lama bila partisinya berbeda (CREATE OR REPLACE tidak bisa
-- mengganti spesifikasi partisi). Aman dijalankan pada proses pertama.
DROP TABLE IF EXISTS `silver.fact_orders`;

CREATE OR REPLACE TABLE `silver.fact_orders`
PARTITION BY RANGE_BUCKET(order_ym, GENERATE_ARRAY(201901, 202712, 1))
CLUSTER BY status, country, category AS
SELECT
  oi.id AS order_item_id,
  o.order_id,
  o.user_id,
  DATE(o.created_at) AS order_date,
  CAST(FORMAT_DATE('%Y%m', DATE(o.created_at)) AS INT64) AS order_ym,
  o.created_at,
  IFNULL(o.status, 'Unknown') AS status,
  CASE WHEN o.status IN ('Cancelled', 'Returned') THEN 1 ELSE 0 END AS is_returned_or_cancelled,
  o.num_of_item,
  ROUND(oi.sale_price, 2) AS sale_price,
  IFNULL(p.category, 'Uncategorized') AS category,
  IFNULL(p.brand, 'No Brand') AS brand,
  IFNULL(u.gender, 'Unknown') AS gender,
  IFNULL(u.age, 0) AS age,
  IFNULL(u.country, 'Unknown') AS country,
  IFNULL(u.traffic_source, 'Unknown') AS traffic_source,
  o.ingested_at AS updated_at          -- versi baris, dipakai oleh CDC
FROM `bronze.order_items` oi
JOIN `bronze.orders`   o ON oi.order_id   = o.order_id
JOIN `bronze.products` p ON oi.product_id = p.id
JOIN `bronze.users`    u ON o.user_id     = u.id
WHERE o.created_at IS NOT NULL;

-- Validasi: jumlah baris dan rentang tanggal Silver
-- Hasil: 180645 baris, 2019-01-13 sampai 2026-12-06
SELECT COUNT(*) AS baris, MIN(order_date) AS awal, MAX(order_date) AS akhir
FROM `silver.fact_orders`;

-- Validasi: join bertahap tidak membuang baris (semua 180645)
SELECT
  (SELECT MIN(created_at) FROM `bronze.orders`) AS orders_awal,
  (SELECT MAX(created_at) FROM `bronze.orders`) AS orders_akhir,
  (SELECT COUNT(*) FROM `bronze.order_items` oi
     JOIN `bronze.orders` o ON oi.order_id = o.order_id) AS setelah_join_orders,
  (SELECT COUNT(*) FROM `bronze.order_items` oi
     JOIN `bronze.orders` o ON oi.order_id = o.order_id
     JOIN `bronze.products` p ON oi.product_id = p.id) AS setelah_join_products,
  (SELECT COUNT(*) FROM `bronze.order_items` oi
     JOIN `bronze.orders` o ON oi.order_id = o.order_id
     JOIN `bronze.products` p ON oi.product_id = p.id
     JOIN `bronze.users` u ON o.user_id = u.id) AS setelah_join_users;


-- ============================================================================
-- TAHAP 3: UJI OPTIMASI, BYTES PROCESSED (Materi 10)
-- Catat "Bytes processed" (tab Job information) setiap query.
-- Hasil: Query A 4,52 MB (289 ms) vs Query B 319,92 KB (173 ms), hemat sekitar 93%.
-- Kedua query menghasilkan 3247 item dan total 195580.55.
-- ============================================================================

-- Tabel pembanding TANPA partisi dan cluster
CREATE OR REPLACE TABLE `silver.fact_orders_unopt` AS
SELECT * FROM `silver.fact_orders`;

-- Query A: SEBELUM optimasi
SELECT status, COUNT(*) AS jumlah, ROUND(SUM(sale_price), 2) AS total
FROM `silver.fact_orders_unopt`
WHERE order_ym BETWEEN 202601 AND 202603
  AND status = 'Complete'
GROUP BY status;

-- Query B: SESUDAH optimasi (partisi order_ym + cluster status, country, category)
SELECT status, COUNT(*) AS jumlah, ROUND(SUM(sale_price), 2) AS total
FROM `silver.fact_orders`
WHERE order_ym BETWEEN 202601 AND 202603
  AND status = 'Complete'
GROUP BY status;


-- ============================================================================
-- TAHAP 4: ETL INKREMENTAL / CDC (Materi 9)
-- Sumber publik tidak bisa diubah, jadi perubahan disimulasikan dengan tabel
-- delta: 50 pesanan Complete diubah menjadi Returned.
-- ============================================================================

-- Kondisi SEBELUM (hasil: Shipped 54041, Complete 45526, Processing 36204,
-- Cancelled 26997, Returned 17877)
SELECT status, COUNT(*) AS jumlah
FROM `silver.fact_orders`
GROUP BY status
ORDER BY jumlah DESC;

-- 4A. Simulasi data perubahan dari sumber
CREATE OR REPLACE TABLE `bronze.orders_delta` AS
SELECT * REPLACE (
  'Returned' AS status,
  CURRENT_TIMESTAMP() AS returned_at,
  CURRENT_TIMESTAMP() AS ingested_at
)
FROM `bronze.orders`
WHERE status = 'Complete'
LIMIT 50;

-- 4B. View transformasi delta (aturan sama seperti Silver) + deduplikasi
CREATE OR REPLACE VIEW `silver.v_fact_orders_delta` AS
SELECT
  oi.id AS order_item_id,
  o.order_id,
  o.user_id,
  DATE(o.created_at) AS order_date,
  CAST(FORMAT_DATE('%Y%m', DATE(o.created_at)) AS INT64) AS order_ym,
  o.created_at,
  IFNULL(o.status, 'Unknown') AS status,
  CASE WHEN o.status IN ('Cancelled', 'Returned') THEN 1 ELSE 0 END AS is_returned_or_cancelled,
  o.num_of_item,
  ROUND(oi.sale_price, 2) AS sale_price,
  IFNULL(p.category, 'Uncategorized') AS category,
  IFNULL(p.brand, 'No Brand') AS brand,
  IFNULL(u.gender, 'Unknown') AS gender,
  IFNULL(u.age, 0) AS age,
  IFNULL(u.country, 'Unknown') AS country,
  IFNULL(u.traffic_source, 'Unknown') AS traffic_source,
  o.ingested_at AS updated_at
FROM `bronze.orders_delta` o
JOIN `bronze.order_items` oi ON oi.order_id   = o.order_id
JOIN `bronze.products`    p  ON oi.product_id = p.id
JOIN `bronze.users`       u  ON o.user_id     = u.id
WHERE o.created_at IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY oi.id ORDER BY o.ingested_at DESC) = 1;

-- ---------------------------------------------------------------------------
-- OPSI A: MERGE. BUTUH DML. Di akun Sandbox DITOLAK dengan pesan:
-- "Billing has not been enabled for this project ... DML queries are not
-- allowed in the free tier." Jalankan hanya pada akun dengan billing aktif.
-- Jalankan 2 kali: eksekusi kedua harus mengubah 0 baris (idempoten).
-- ---------------------------------------------------------------------------
/*
MERGE `silver.fact_orders` AS target
USING `silver.v_fact_orders_delta` AS source
ON target.order_item_id = source.order_item_id
WHEN MATCHED AND target.status != source.status THEN
  UPDATE SET
    status = source.status,
    is_returned_or_cancelled = source.is_returned_or_cancelled,
    updated_at = source.updated_at
WHEN NOT MATCHED THEN
  INSERT (
    order_item_id, order_id, user_id, order_date, order_ym, created_at, status,
    is_returned_or_cancelled, num_of_item, sale_price, category, brand,
    gender, age, country, traffic_source, updated_at
  )
  VALUES (
    source.order_item_id, source.order_id, source.user_id, source.order_date, source.order_ym, source.created_at, source.status,
    source.is_returned_or_cancelled, source.num_of_item, source.sale_price, source.category, source.brand,
    source.gender, source.age, source.country, source.traffic_source, source.updated_at
  );
*/

-- ---------------------------------------------------------------------------
-- OPSI B (DIPAKAI di Sandbox, tanpa DML): bangun ulang tabel, ambil versi
-- terbaru tiap order_item_id berdasarkan updated_at. Jangan jalankan bersama Opsi A.
-- Jalankan 2 kali: hasil cek di bawah harus tetap sama (idempoten).
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE `silver.fact_orders`
PARTITION BY RANGE_BUCKET(order_ym, GENERATE_ARRAY(201901, 202712, 1))
CLUSTER BY status, country, category AS
WITH gabungan AS (
  SELECT * FROM `silver.v_fact_orders_delta`
  UNION ALL
  SELECT * FROM `silver.fact_orders`
)
SELECT * EXCEPT(rn)
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_item_id ORDER BY updated_at DESC) AS rn
  FROM gabungan
)
WHERE rn = 1;

-- Kondisi SESUDAH. Hasil: total 180645, complete 45450 (-76), returned 17953 (+76)
SELECT
  COUNT(*) AS total_baris,
  COUNTIF(status = 'Complete') AS complete,
  COUNTIF(status = 'Returned') AS returned
FROM `silver.fact_orders`;


-- ============================================================================
-- TAHAP 5: KEAMANAN DAN TATA KELOLA PII (Materi 12)
-- View di dataset gold agar staf magang cukup diberi akses ke gold.
-- ============================================================================
CREATE OR REPLACE VIEW `gold.vw_users_masked` AS
SELECT
  id AS user_id,
  CONCAT(LEFT(first_name, 1), '***') AS first_name_masked,
  CONCAT(LEFT(last_name, 1), '***')  AS last_name_masked,
  REGEXP_REPLACE(email, r'(^.).*(@.*$)', r'\1***\2') AS email_masked,
  gender,
  age,
  city,
  country,
  '*** CONFIDENTIAL ADDRESS ***' AS street_address_masked
FROM `bronze.users`;

-- Bukti: data asli vs data tersamar (contoh Mary -> M***, marybond@example.net -> m***@example.net)
SELECT
  u.first_name AS nama_asli, m.first_name_masked,
  u.email AS email_asli, m.email_masked
FROM `bronze.users` u
JOIN `gold.vw_users_masked` m ON u.id = m.user_id
LIMIT 10;

-- LANGKAH DI CONSOLE (bukan SQL):
-- 1. Dataset bronze > Sharing > Authorize Views > tambahkan gold.vw_users_masked.
-- 2. Beri staf magang peran BigQuery Data Viewer hanya pada dataset gold.
-- 3. Data lineage: tab Lineage memerlukan billing (tidak tersedia di Sandbox),
--    jadi dibuat diagram lineage manual pada laporan.


-- ============================================================================
-- TAHAP 6: LAPISAN GOLD DAN OLAP (Materi 11 dan 13)
-- ============================================================================

-- 6A. Mart DETAIL untuk dashboard (tanpa baris subtotal, aman dijumlahkan di Looker)
CREATE OR REPLACE TABLE `gold.mart_sales_daily`
CLUSTER BY country, category AS
SELECT
  order_date,
  country,
  category,
  COUNT(DISTINCT order_id) AS total_orders,
  COUNT(order_item_id) AS total_items,
  ROUND(SUM(sale_price), 2) AS total_revenue,
  ROUND(SUM(IF(is_returned_or_cancelled = 0, sale_price, 0)), 2) AS revenue_bersih,
  SUM(is_returned_or_cancelled) AS total_returned_cancelled,
  ROUND(SAFE_DIVIDE(SUM(is_returned_or_cancelled), COUNT(order_item_id)) * 100, 2) AS return_rate_pct
FROM `silver.fact_orders`
GROUP BY order_date, country, category;

-- 6B. ROLLUP + peringkat (tabel analisis; JANGAN dijadikan sumber grafik
--     penjumlahan di Looker karena berisi baris subtotal)
CREATE OR REPLACE TABLE `gold.mart_olap_rollup` AS
WITH base AS (
  SELECT
    FORMAT_DATE('%Y-%m', order_date) AS bulan_order,
    country,
    category,
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(order_item_id) AS total_items,
    ROUND(SUM(sale_price), 2) AS total_revenue,
    SUM(is_returned_or_cancelled) AS total_returned_cancelled,
    ROUND(SAFE_DIVIDE(SUM(is_returned_or_cancelled), COUNT(order_item_id)) * 100, 2) AS return_rate_pct
  FROM `silver.fact_orders`
  GROUP BY ROLLUP (1, 2, 3)
),
berlevel AS (
  SELECT *,
    CASE
      WHEN bulan_order IS NULL THEN 'Total keseluruhan'
      WHEN country IS NULL THEN 'Subtotal per bulan'
      WHEN category IS NULL THEN 'Subtotal per bulan dan negara'
      ELSE 'Detail'
    END AS level_agregasi
  FROM base
)
SELECT
  IFNULL(bulan_order, 'ALL MONTHS') AS bulan_order,
  IFNULL(country, 'ALL COUNTRIES') AS country,
  IFNULL(category, 'ALL CATEGORIES') AS category,
  level_agregasi,
  total_orders,
  total_items,
  total_revenue,
  total_returned_cancelled,
  return_rate_pct,
  IF(level_agregasi = 'Detail',
     RANK() OVER (PARTITION BY bulan_order, country, level_agregasi ORDER BY total_revenue DESC),
     NULL) AS revenue_rank
FROM berlevel;

-- 6C. Tiga kategori teratas per negara, November 2026
SELECT bulan_order, country, category, total_revenue, revenue_rank
FROM `gold.mart_olap_rollup`
WHERE level_agregasi = 'Detail' AND revenue_rank <= 3 AND bulan_order = '2026-11'
ORDER BY country, revenue_rank;

-- 6D. Window function: pertumbuhan bulanan dan total kumulatif
WITH bulanan AS (
  SELECT DATE_TRUNC(order_date, MONTH) AS bulan, SUM(total_revenue) AS revenue
  FROM `gold.mart_sales_daily`
  GROUP BY bulan
)
SELECT
  bulan,
  ROUND(revenue, 2) AS revenue,
  ROUND(LAG(revenue) OVER (ORDER BY bulan), 2) AS revenue_bulan_lalu,
  ROUND(SAFE_DIVIDE(revenue - LAG(revenue) OVER (ORDER BY bulan),
                    LAG(revenue) OVER (ORDER BY bulan)) * 100, 2) AS pertumbuhan_pct,
  ROUND(SUM(revenue) OVER (ORDER BY bulan), 2) AS revenue_kumulatif
FROM bulanan
ORDER BY bulan;


-- ============================================================================
-- TAHAP 7: BIGQUERY ML (Materi 14)
-- Label: 1 = pesanan Returned atau Cancelled, 0 = lainnya.
-- Split deterministik 80/20 berbasis hash order_item_id (sisa 0-7 latih, 8-9 uji).
-- ============================================================================

-- 7A. Pembagian data. Hasil: latih 144803 (24.91% berisiko), uji 35842 (24.78%)
SELECT
  IF(MOD(ABS(FARM_FINGERPRINT(CAST(order_item_id AS STRING))), 10) < 8, 'latih', 'uji') AS bagian,
  COUNT(*) AS jumlah,
  ROUND(AVG(is_returned_or_cancelled) * 100, 2) AS persen_berisiko
FROM `silver.fact_orders`
GROUP BY bagian;

-- 7B. Latih model (regresi logistik; kelas tidak seimbang diberi bobot otomatis;
--     NO_SPLIT karena data uji dipisah manual)
CREATE OR REPLACE MODEL `gold.model_retur_pesanan`
OPTIONS (
  model_type = 'LOGISTIC_REG',
  input_label_cols = ['is_returned_or_cancelled'],
  auto_class_weights = TRUE,
  data_split_method = 'NO_SPLIT'
) AS
SELECT
  is_returned_or_cancelled,
  category, brand, gender, age, country, traffic_source,
  sale_price, num_of_item
FROM `silver.fact_orders`
WHERE MOD(ABS(FARM_FINGERPRINT(CAST(order_item_id AS STRING))), 10) < 8;

-- 7C. Evaluasi pada DATA UJI.
-- Hasil: precision 0.2484, recall 0.4823, accuracy 0.5102, f1 0.3279, roc_auc 0.5009
SELECT
  ROUND(precision, 4) AS precision,
  ROUND(recall, 4) AS recall,
  ROUND(accuracy, 4) AS accuracy,
  ROUND(f1_score, 4) AS f1_score,
  ROUND(roc_auc, 4) AS roc_auc
FROM ML.EVALUATE(
  MODEL `gold.model_retur_pesanan`,
  (
    SELECT
      is_returned_or_cancelled, category, brand, gender, age,
      country, traffic_source, sale_price, num_of_item
    FROM `silver.fact_orders`
    WHERE MOD(ABS(FARM_FINGERPRINT(CAST(order_item_id AS STRING))), 10) >= 8
  )
);

-- 7D. Simpan hasil prediksi (data uji) untuk dashboard.
--     Probabilitas diambil dengan filter label = 1 (bukan OFFSET).
CREATE OR REPLACE TABLE `gold.hasil_prediksi_retur` AS
SELECT
  order_item_id,
  order_id,
  order_date,
  country,
  category,
  traffic_source,
  sale_price,
  status AS status_aktual,
  is_returned_or_cancelled AS aktual,
  predicted_is_returned_or_cancelled AS prediksi_risiko,
  ROUND((SELECT p.prob
         FROM UNNEST(predicted_is_returned_or_cancelled_probs) p
         WHERE p.label = 1), 4) AS probabilitas_berisiko
FROM ML.PREDICT(
  MODEL `gold.model_retur_pesanan`,
  (
    SELECT
      order_item_id, order_id, order_date, status, is_returned_or_cancelled,
      category, brand, gender, age, country, traffic_source, sale_price, num_of_item
    FROM `silver.fact_orders`
    WHERE MOD(ABS(FARM_FINGERPRINT(CAST(order_item_id AS STRING))), 10) >= 8
  )
);

-- Cek isi tabel prediksi (35842 baris)
SELECT * FROM `gold.hasil_prediksi_retur` LIMIT 10;

-- ============================================================================
-- SUMBER DASHBOARD LOOKER STUDIO (hanya lapisan Gold):
--   Halaman 1: gold.mart_sales_daily
--   Halaman 2: gold.hasil_prediksi_retur
-- ============================================================================
