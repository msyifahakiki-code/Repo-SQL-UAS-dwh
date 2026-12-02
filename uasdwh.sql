-- ============================================================================
-- TAHAP 1: INISIASI DATASET MEDALLION & LAPISAN BRONZE (MATERI 11)
-- ============================================================================
CREATE SCHEMA IF NOT EXISTS `bronze`;
CREATE SCHEMA IF NOT EXISTS `silver`;
CREATE SCHEMA IF NOT EXISTS `gold`;

CREATE OR REPLACE TABLE `bronze.orders` AS
SELECT * FROM `bigquery-public-data.thelook_ecommerce.orders`;

CREATE OR REPLACE TABLE `bronze.order_items` AS
SELECT * FROM `bigquery-public-data.thelook_ecommerce.order_items`;

CREATE OR REPLACE TABLE `bronze.users` AS
SELECT * FROM `bigquery-public-data.thelook_ecommerce.users`;

CREATE OR REPLACE TABLE `bronze.products` AS
SELECT * FROM `bigquery-public-data.thelook_ecommerce.products`;


-- ============================================================================
-- TAHAP 2: LAPISAN SILVER - TRANSFORMASI, OPTIMASI, CDC & MASKING (MATERI 9, 10, 12)
-- ============================================================================

-- 2A. Pembersihan Data, Join & Optimasi (Materi 10: PARTITION & CLUSTER)
CREATE OR REPLACE TABLE `silver.fact_orders`
PARTITION BY order_date
CLUSTER BY status, country, category AS
SELECT
  oi.id AS order_item_id,
  o.order_id,
  o.user_id,
  DATE(o.created_at) AS order_date,
  o.created_at,
  IFNULL(o.status, 'Unknown') AS status,
  CASE 
    WHEN o.status IN ('Cancelled', 'Returned') THEN 1 
    ELSE 0 
  END AS is_returned_or_cancelled,
  o.num_of_item,
  ROUND(oi.sale_price, 2) AS sale_price,
  IFNULL(p.category, 'Uncategorized') AS category,
  IFNULL(p.brand, 'No Brand') AS brand,
  IFNULL(u.gender, 'Unknown') AS gender,
  IFNULL(u.age, 0) AS age,
  IFNULL(u.country, 'Unknown') AS country,
  IFNULL(u.traffic_source, 'Unknown') AS traffic_source
FROM `bronze.order_items` oi
JOIN `bronze.orders` o ON oi.order_id = o.order_id
JOIN `bronze.products` p ON oi.product_id = p.id
JOIN `bronze.users` u ON o.user_id = u.id
WHERE o.created_at IS NOT NULL;

-- 2B. Simulasi Pembaruan Inkremental / CDC (Materi 9)
/*
-- SINTAKS MERGE STANDAR (Untuk akun Non-Sandbox / Billing aktif):
MERGE `silver.fact_orders` AS target
USING (
  SELECT
    oi.id AS order_item_id, o.order_id, o.user_id, DATE(o.created_at) AS order_date,
    o.created_at, IFNULL(o.status, 'Unknown') AS status,
    CASE WHEN o.status IN ('Cancelled', 'Returned') THEN 1 ELSE 0 END AS is_returned_or_cancelled,
    o.num_of_item, ROUND(oi.sale_price, 2) AS sale_price,
    IFNULL(p.category, 'Uncategorized') AS category, IFNULL(p.brand, 'No Brand') AS brand,
    IFNULL(u.gender, 'Unknown') AS gender, IFNULL(u.age, 0) AS age,
    IFNULL(u.country, 'Unknown') AS country, IFNULL(u.traffic_source, 'Unknown') AS traffic_source
  FROM `bronze.order_items` oi
  JOIN `bronze.orders` o ON oi.order_id = o.order_id
  JOIN `bronze.products` p ON oi.product_id = p.id
  JOIN `bronze.users` u ON o.user_id = u.id
  WHERE DATE(o.created_at) >= (SELECT DATE_SUB(MAX(DATE(created_at)), INTERVAL 7 DAY) FROM `bronze.orders`)
) AS source
ON target.order_item_id = source.order_item_id
WHEN MATCHED AND target.status != source.status THEN
  UPDATE SET target.status = source.status, target.is_returned_or_cancelled = source.is_returned_or_cancelled
WHEN NOT MATCHED THEN
  INSERT (
    order_item_id, order_id, user_id, order_date, created_at, status,
    is_returned_or_cancelled, num_of_item, sale_price, category, brand,
    gender, age, country, traffic_source
  )
  VALUES (
    source.order_item_id, source.order_id, source.user_id, source.order_date, source.created_at, source.status,
    source.is_returned_or_cancelled, source.num_of_item, source.sale_price, source.category, source.brand,
    source.gender, source.age, source.country, source.traffic_source
  );
*/

-- EKUIVALEN CDC BEBAS DML UNTUK BIGQUERY SANDBOX (Deduplikasi dengan ROW_NUMBER):
CREATE OR REPLACE TABLE `silver.fact_orders`
PARTITION BY order_date
CLUSTER BY status, country, category AS
WITH data_baru AS (
  SELECT
    oi.id AS order_item_id,
    o.order_id,
    o.user_id,
    DATE(o.created_at) AS order_date,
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
    IFNULL(u.traffic_source, 'Unknown') AS traffic_source
  FROM `bronze.order_items` oi
  JOIN `bronze.orders` o ON oi.order_id = o.order_id
  JOIN `bronze.products` p ON oi.product_id = p.id
  JOIN `bronze.users` u ON o.user_id = u.id
  WHERE DATE(o.created_at) >= (SELECT DATE_SUB(MAX(DATE(created_at)), INTERVAL 7 DAY) FROM `bronze.orders`)
),
gabungan AS (
  SELECT * FROM data_baru
  UNION ALL
  SELECT * FROM `silver.fact_orders`
)
SELECT * EXCEPT(rn)
FROM (
  SELECT *, ROW_NUMBER() OVER(PARTITION BY order_item_id ORDER BY created_at DESC) AS rn
  FROM gabungan
)
WHERE rn = 1;

-- 2C. Keamanan & Tata Kelola Data PII (Materi 12: Data Masking View)
CREATE OR REPLACE VIEW `silver.vw_users_masked` AS
SELECT
  id AS user_id,
  first_name,
  CONCAT(LEFT(last_name, 1), '***') AS last_name_masked,
  REGEXP_REPLACE(email, r'(^.).*(@.*$)', r'\1***\2') AS email_masked,
  gender,
  age,
  city,
  country,
  '*** CONFIDENTIAL ADDRESS ***' AS street_address_masked
FROM `bronze.users`;


-- ============================================================================
-- TAHAP 3: LAPISAN GOLD - OLAP & BIGQUERY ML (MATERI 13 & 14)
-- ============================================================================

-- 3A. Analisis Multidimensi OLAP dengan ROLLUP & Window Function (Materi 13)
CREATE OR REPLACE TABLE `gold.mart_sales_summary` AS
WITH base_sales AS (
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
  GROUP BY ROLLUP(bulan_order, country, category)
)
SELECT
  IFNULL(bulan_order, 'ALL MONTHS') AS bulan_order,
  IFNULL(country, 'ALL COUNTRIES') AS country,
  IFNULL(category, 'ALL CATEGORIES') AS category,
  total_orders,
  total_items,
  total_revenue,
  total_returned_cancelled,
  return_rate_pct,
  RANK() OVER(PARTITION BY bulan_order, country ORDER BY total_revenue DESC) AS revenue_rank
FROM base_sales
WHERE bulan_order IS NOT NULL;

-- 3B. Pelatihan Model Machine Learning (Materi 14: BigQuery ML)
CREATE OR REPLACE MODEL `gold.model_retur_pesanan`
OPTIONS(
  model_type = 'LOGISTIC_REG',
  input_label_cols = ['is_returned_or_cancelled'],
  auto_class_weights = TRUE
) AS
SELECT
  is_returned_or_cancelled,
  category,
  brand,
  gender,
  age,
  country,
  traffic_source,
  sale_price,
  num_of_item
FROM `silver.fact_orders`
WHERE MOD(ABS(FARM_FINGERPRINT(CAST(order_item_id AS STRING))), 10) < 8;

-- 3C. Evaluasi Model ML (Materi 14)
SELECT
  ROUND(precision, 4) AS precision,
  ROUND(recall, 4) AS recall,
  ROUND(accuracy, 4) AS accuracy,
  ROUND(f1_score, 4) AS f1_score,
  ROUND(roc_auc, 4) AS roc_auc
FROM ML.EVALUATE(MODEL `gold.model_retur_pesanan`);

-- 3D. Simpan Hasil Prediksi ke Lapisan Gold untuk Looker Studio (Materi 14)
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
  predicted_is_returned_or_cancelled AS prediksi_risiko,
  ROUND(predicted_is_returned_or_cancelled_probs[OFFSET(0)].prob, 4) AS probabilitas_berisiko
FROM ML.PREDICT(
  MODEL `gold.model_retur_pesanan`,
  (
    SELECT
      order_item_id,
      order_id,
      order_date,
      status,
      category,
      brand,
      gender,
      age,
      country,
      traffic_source,
      sale_price,
      num_of_item
    FROM `silver.fact_orders`
    WHERE MOD(ABS(FARM_FINGERPRINT(CAST(order_item_id AS STRING))), 10) >= 8
  )
);
