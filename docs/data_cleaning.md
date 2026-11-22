# RetailPulse — Data Cleaning & Transformation

## 1. Objective

Menghasilkan dataset penjualan retail yang bersih, konsisten, dan relevan untuk historical analytics menggunakan Hadoop serta streaming analytics menggunakan Apache Spark.

## 2. Input Dataset

- File: `data/processed/integrated_sales.csv`
- Total input records: 112,650
- Total input columns: 40
- Data grain: one row per order item

## 3. Data Cleaning Strategy

| Data Quality Issue | Handling Method |
|---|---|
| Non-delivered orders | Excluded from completed sales analytics |
| Missing required identifiers | Record quarantine |
| Invalid order item ID | Record quarantine |
| Missing or negative price | Record quarantine |
| Invalid purchase timestamp | Record quarantine |
| Missing freight value | Filled with zero and recorded |
| Missing product category | Standardized as Unknown |
| Missing seller business segment | Standardized as Unknown |
| Duplicate composite keys | Deduplication and logging |

Non-delivered orders are excluded from the analytical scope, not classified as corrupted data.

## 4. Data Augmentation

Features added:

- `sales_month`: period derived from purchase timestamp.
- `sales_hour`: hour derived from purchase timestamp.
- `gross_amount`: price plus freight value.
- `source_seller_matched`: indicates marketing enrichment coverage.
- `category`: standardized category label.

## 5. Dimensional Data Reduction

Feature selection is used to reduce the dataset from 40 columns to 15 analytical columns.

The selected features preserve identifiers, timestamps, category information, financial metrics, and seller enrichment information needed for downstream analysis.

## 6. Output Dataset

- `data/processed/clean_sales.csv`
- `data/processed/rejected_records.csv`
- `data/processed/excluded_orders.csv`
- `outputs/quality/cleaning_report.json`

## 7. Execution

Run from the project root:

```bash
python src/etl/clean.py
python src/etl/transform_features.py
```

## 8. Validation Results

Complete this section after executing the scripts.

- Clean records:
- Rejected records:
- Excluded records:
- Final columns: 15
- Duplicate item keys:
- Total revenue (BRL):
- Missing required values:
- Validation status:

## 9. Data Limitations

Marketing Funnel enrichment covers only a small portion of the transactional dataset. Seller segment analyses must therefore distinguish between enriched records and records with unknown segment information.

Completed sales are defined as delivered orders for this project. This is an analytical assumption and not a universal accounting revenue-recognition rule.