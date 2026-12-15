# Proyek UAS Data Warehouse: thelook_ecommerce di BigQuery

Implementasi Cloud Data Warehouse dengan arsitektur Medallion (Bronze, Silver, Gold),
pembaruan inkremental, optimasi partisi dan cluster, masking data pribadi, OLAP,
BigQuery ML, dan dashboard Looker Studio (Data Studio).

- Mata kuliah: Data Warehouse, Universitas Jenderal Soedirman
- Kelompok: [ISI]
- Anggota: [ISI nama dan NIM]
- Dashboard (akses publik): https://datastudio.google.com/reporting/679345ba-94eb-4174-9c10-daa18e5d29a4
- Laporan: [ISI]

## Cara menjalankan
1. Buka console.cloud.google.com/bigquery dan pilih project (akun Sandbox cukup).
2. Buka `uasdwh.sql`. Jalankan **blok demi blok** (blok teksnya, lalu Run), bukan seluruh berkas sekaligus.
3. Semua dataset berlokasi **US** agar bisa dikueri bersama dataset publik.
4. Matikan cache saat uji Tahap 3 (More > Query settings > hapus centang "Use cached results").

## Pemetaan ke ketentuan UAS
| Materi | Implementasi | Tahap |
| --- | --- | --- |
| Mg 9 | Tabel delta, view delta, MERGE (Opsi A) dan padanan tanpa DML (Opsi B) | 4 |
| Mg 10 | Partisi integer range `order_ym`, cluster, uji bytes processed | 2, 3 |
| Mg 11 | Dataset bronze, silver, gold | 1, 2, 6 |
| Mg 12 | View bermasking, authorized view (lineage manual karena Sandbox) | 5 |
| Mg 13 | ROLLUP, RANK, LAG, SUM OVER | 6 |
| Mg 14 | BQML LOGISTIC_REG, ML.EVALUATE, ML.PREDICT, dashboard | 7 |

## Hasil eksekusi
| Item | Hasil |
| --- | --- |
| Bronze | orders 124.439, order_items 180.645, users 100.000, products 29.120 |
| Rentang tanggal | 2019-01-13 sampai 2026-12-06 |
| Silver `fact_orders` | 180.645 baris |
| Bytes processed (Complete, Jan sampai Mar 2026) | tanpa partisi 4,52 MB, dengan partisi dan cluster 319,92 KB (hemat sekitar 93%) |
| Hasil query A dan B | identik: 3.247 item, total 195.580,55 |
| Pembaruan inkremental | 76 item Complete menjadi Returned (45.526 jadi 45.450 dan 17.877 jadi 17.953), total tetap 180.645 |
| Data latih / uji | 144.803 (24,91% berisiko) / 35.842 (24,78% berisiko) |
| Evaluasi model | precision 0,2484, recall 0,4823, accuracy 0,5102, F1 0,3279, ROC AUC 0,5009 |
| Dashboard | revenue_bersih 8.037.658,61; total_items 180.645; Return Rate 0,25 |

## Diagram orkestrasi
```mermaid
flowchart LR
  S[(thelook_ecommerce)] --> B[Bronze + ingested_at]
  B --> SV[Silver fact_orders]
  D[orders_delta] --> V[v_fact_orders_delta]
  V --> C{CDC: MERGE atau Opsi B}
  SV --> C
  C --> SV
  SV --> G1[Gold mart_sales_daily]
  SV --> G2[Gold mart_olap_rollup]
  SV --> ML[BigQuery ML model_retur_pesanan]
  ML --> G3[Gold hasil_prediksi_retur]
  G1 --> L[Looker Studio]
  G3 --> L
```

## Catatan penting (Sandbox)
- **MERGE ditolak** pada akun tanpa billing ("DML queries are not allowed in the free tier"). Karena itu dipakai Opsi B (ROW_NUMBER berdasarkan `updated_at`). Kode MERGE tetap ada (dikomentari) untuk akun dengan billing.
- **Batas 60 hari:** partisi berbasis tanggal dihapus otomatis, jadi dipakai partisi integer range `order_ym`. Seluruh tabel tetap kedaluwarsa 60 hari setelah dibuat (tabel dibuat 7 Desember 2026, kedaluwarsa 5 Februari 2027).
- **Data lineage** memerlukan billing, jadi dibuat diagram lineage manual pada laporan.
- **Model** belum lebih baik daripada tebakan acak (ROC AUC 0,5009) karena dataset sintetis. Dibahas jujur pada laporan.
- `mart_olap_rollup` berisi baris subtotal; untuk grafik penjumlahan gunakan `mart_sales_daily`.
- Data sumber sintetis dan dapat berubah dari waktu ke waktu.
