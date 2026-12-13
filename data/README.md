# Data RetailPulse

Folder ini berisi sampel kecil dan fixture. Dataset mentah dan hasil ETL tidak di-commit.

## Sumber

| Sumber | Tautan | Tanggal akses | Lisensi |
| --- | --- | --- | --- |
| A: Brazilian E-Commerce Public Dataset by Olist | https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce | [isi tanggal akses] | [isi lisensi dari halaman Kaggle] |
| B: Marketing Funnel by Olist | https://www.kaggle.com/datasets/olistbr/marketing-funnel-olist | [isi tanggal akses] | [isi lisensi dari halaman Kaggle] |

## Jumlah record per file

| File | Sumber | Record | Kolom |
| --- | --- | ---: | ---: |
| olist_orders_dataset.csv | A | 99.441 | 8 |
| olist_order_items_dataset.csv | A | 112.650 | 7 |
| olist_products_dataset.csv | A | 32.951 | 9 |
| olist_customers_dataset.csv | A | 99.441 | 5 |
| product_category_name_translation.csv | A | 71 | 2 |
| olist_closed_deals_dataset.csv | B | 842 | 14 |

Jumlah record tidak termasuk baris header.

## Hasil ETL

| Berkas | Isi | Baris |
| --- | --- | ---: |
| integrated_sales.csv | Hasil join enam tabel (40 kolom) | 112.650 |
| clean_sales.csv | Pesanan delivered setelah cleaning (15 kolom) | 110.197 |
| historical_sales.csv | 80% pesanan terlama, masuk HDFS | 88.300 |
| replay_sales.csv | 20% pesanan terbaru, sumber replay streaming | 21.897 |

Pesanan di historical_sales.csv dan replay_sales.csv tidak beririsan.

## Penempatan

```text
data/raw/         enam CSV Kaggle
data/processed/   hasil ETL
data/samples/     sampel kecil dan fixture
```

Folder raw dan processed diabaikan Git.
