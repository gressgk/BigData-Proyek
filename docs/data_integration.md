# Data Extraction & Integration — RetailPulse

## 1. Objective

Mengintegrasikan enam file CSV dari dua dataset Kaggle menjadi satu dataset transaksi retail yang siap digunakan dalam tahap data cleaning dan transformation.

## 2. Data Sources

**Source 1:** Brazilian E-Commerce Public Dataset by Olist.

**Source 2:** Marketing Funnel by Olist.

## 3. Integration Strategy

Dataset `olist_order_items_dataset.csv` digunakan sebagai base table dengan grain satu baris per order item.

Seluruh tabel pendukung digabung menggunakan left join dengan key berikut:

| Dataset | Join Key |
|---|---|
| Orders | `order_id` |
| Products | `product_id` |
| Customers | `customer_id` |
| Category Translation | `product_category_name` |
| Closed Deals | `seller_id` |

## 4. Integrity Validation

Setiap proses join menggunakan `validate="many_to_one"` untuk memastikan tabel referensi tidak menyebabkan duplikasi transaksi.

Jumlah baris sebelum dan sesudah join diperiksa secara otomatis.

## 5. Expected Output

- File: `data/processed/integrated_sales.csv`
- Expected records: 112.650
- Data grain: satu baris per order item
- Format: CSV
- Status: Raw integrated data, belum dibersihkan

## 6. Known Data Limitations

- Data Closed Deals hanya mencakup sebagian kecil seller dalam dataset transaksi.
- Missing values belum ditangani pada tahap integrasi.
- Filter berdasarkan status pesanan belum diterapkan.
- Data augmentation dan dimensional reduction akan dilakukan pada tahap berikutnya.

## 7. Execution

Jalankan dari root repository:

```bash
python src/etl/transform.py
```

## 8. Validation Results

*Lengkapi setelah menjalankan proses integrasi.*

- Actual row count:
- Actual column count:
- Duplicate order-item keys:
- Join validation status:
- Execution errors: