# RetailPulse: Data Dictionary

Tipe data dan jumlah missing berasal dari header CSV asli. Arti kolom mengacu pada deskripsi dataset Olist di Kaggle dan perlu ditinjau tim.

## orders, 99,441 rows

| Column | Pandas dtype | Missing | Meaning |
|---|---|---:|---|
| `order_id` | `str` | 0 | ID unik pesanan |
| `customer_id` | `str` | 0 | Key ke tabel customers; setiap pesanan punya customer_id sendiri |
| `order_status` | `str` | 0 | Status pesanan (delivered, shipped, canceled, dan lainnya) |
| `order_purchase_timestamp` | `str` | 0 | Waktu pelanggan melakukan pembelian |
| `order_approved_at` | `str` | 160 | Waktu pembayaran disetujui |
| `order_delivered_carrier_date` | `str` | 1,783 | Waktu pesanan diserahkan ke mitra logistik |
| `order_delivered_customer_date` | `str` | 2,965 | Waktu pesanan diterima pelanggan |
| `order_estimated_delivery_date` | `str` | 0 | Estimasi tanggal tiba yang diberikan saat pembelian |

## order_items, 112,650 rows

| Column | Pandas dtype | Missing | Meaning |
|---|---|---:|---|
| `order_id` | `str` | 0 | ID pesanan, key ke tabel orders |
| `order_item_id` | `int64` | 0 | Nomor urut item di dalam satu pesanan |
| `product_id` | `str` | 0 | ID produk, key ke tabel products |
| `seller_id` | `str` | 0 | ID seller, key ke tabel closed_deals |
| `shipping_limit_date` | `str` | 0 | Batas waktu seller menyerahkan barang ke mitra logistik |
| `price` | `float64` | 0 | Harga item dalam BRL, tidak termasuk ongkos kirim |
| `freight_value` | `float64` | 0 | Ongkos kirim item dalam BRL; pada pesanan multi-item dibagi antar item |

## products, 32,951 rows

| Column | Pandas dtype | Missing | Meaning |
|---|---|---:|---|
| `product_id` | `str` | 0 | ID unik produk |
| `product_category_name` | `str` | 610 | Nama kategori produk dalam bahasa Portugis |
| `product_name_lenght` | `float64` | 610 | Jumlah karakter pada nama produk (ejaan kolom sesuai sumber) |
| `product_description_lenght` | `float64` | 610 | Jumlah karakter pada deskripsi produk (ejaan kolom sesuai sumber) |
| `product_photos_qty` | `float64` | 610 | Jumlah foto produk |
| `product_weight_g` | `float64` | 2 | Berat produk dalam gram |
| `product_length_cm` | `float64` | 2 | Panjang produk dalam cm |
| `product_height_cm` | `float64` | 2 | Tinggi produk dalam cm |
| `product_width_cm` | `float64` | 2 | Lebar produk dalam cm |

## customers, 99,441 rows

| Column | Pandas dtype | Missing | Meaning |
|---|---|---:|---|
| `customer_id` | `str` | 0 | Key ke tabel orders; berbeda untuk setiap pesanan |
| `customer_unique_id` | `str` | 0 | ID unik pelanggan yang sama di semua pesanannya |
| `customer_zip_code_prefix` | `int64` | 0 | Lima digit awal kode pos pelanggan |
| `customer_city` | `str` | 0 | Kota pelanggan |
| `customer_state` | `str` | 0 | Kode negara bagian pelanggan (misalnya SP, RJ) |

## categories, 71 rows

| Column | Pandas dtype | Missing | Meaning |
|---|---|---:|---|
| `product_category_name` | `str` | 0 | Nama kategori dalam bahasa Portugis |
| `product_category_name_english` | `str` | 0 | Nama kategori dalam bahasa Inggris |

## closed_deals, 842 rows

| Column | Pandas dtype | Missing | Meaning |
|---|---|---:|---|
| `mql_id` | `str` | 0 | ID marketing qualified lead |
| `seller_id` | `str` | 0 | ID seller, key ke order_items |
| `sdr_id` | `str` | 0 | ID sales development representative yang menangani lead |
| `sr_id` | `str` | 0 | ID sales representative yang menutup kesepakatan |
| `won_date` | `str` | 0 | Tanggal kesepakatan dimenangkan |
| `business_segment` | `str` | 1 | Segmen bisnis seller |
| `lead_type` | `str` | 6 | Tipe lead |
| `lead_behaviour_profile` | `str` | 177 | Profil perilaku lead |
| `has_company` | `object` | 779 | Apakah seller punya badan usaha |
| `has_gtin` | `object` | 778 | Apakah produk seller punya kode GTIN |
| `average_stock` | `str` | 776 | Perkiraan rata-rata stok yang dideklarasikan seller |
| `business_type` | `str` | 10 | Tipe bisnis seller (misalnya reseller, manufaktur) |
| `declared_product_catalog_size` | `float64` | 773 | Ukuran katalog produk yang dideklarasikan seller |
| `declared_monthly_revenue` | `float64` | 0 | Pendapatan bulanan yang dideklarasikan seller |

## clean_sales.csv, historical_sales.csv, replay_sales.csv (15 kolom)

Grain: satu baris per kombinasi `order_id` dan `order_item_id`. Hanya pesanan berstatus delivered. Hasil `transform_features.py` dan `partition.py`.

| Column | Type | Meaning |
|---|---|---|
| `order_id` | string | ID pesanan |
| `order_item_id` | integer | Nomor urut item dalam pesanan |
| `product_id` | string | ID produk |
| `seller_id` | string | ID seller |
| `category` | string | Nama kategori dalam bahasa Inggris; bila tidak ada terjemahan dipakai nama Portugis; bila kosong diisi Unknown |
| `business_segment` | string | Segmen bisnis seller dari Marketing Funnel; Unknown bila seller tidak punya profil |
| `customer_state` | string | Kode negara bagian pelanggan |
| `purchase_timestamp` | string | Waktu pembelian, format YYYY-MM-DD HH:MM:SS |
| `sales_month` | string | Bulan pembelian, format YYYY-MM (fitur turunan) |
| `sales_hour` | integer | Jam pembelian 0 sampai 23 (fitur turunan) |
| `price` | decimal | Harga item dalam BRL, dasar perhitungan revenue |
| `freight_value` | decimal | Ongkos kirim dalam BRL; kosong diisi 0 |
| `gross_amount` | decimal | `price` ditambah `freight_value`, dua desimal (fitur turunan) |
| `order_status` | string | Selalu delivered |
| `source_seller_matched` | boolean | True bila seller punya profil di Marketing Funnel |

Pada tahap batch dan streaming, nilai uang dikonversi ke integer cents (BRL dikali 100) untuk menghindari error floating-point.

## data_quality_report.json

Dihasilkan `src/etl/quality_report.py` di `data/processed/`.

| Field | Meaning |
|---|---|
| `input_rows` | Baris pada hasil integrasi |
| `valid_rows` | Baris bersih |
| `rejected_rows` | Baris ditolak karena tidak valid |
| `duplicate_removed` | Baris ditolak karena key item ganda |
| `excluded_rows` | Baris pesanan bukan delivered (batasan ruang lingkup, bukan data rusak) |
| `join_coverage` | Persentase seller yang cocok dengan Marketing Funnel dan persentase kategori yang punya terjemahan |

Aturan: `valid_rows + rejected_rows + duplicate_removed + excluded_rows = input_rows`.
