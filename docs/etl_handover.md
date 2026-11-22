# RetailPulse — ETL Handover Guide (Member 1 → Members 2 & 3)

## 1. Files to obtain
Kaggle datasets:
1. Brazilian E-Commerce Public Dataset by Olist: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
2. Marketing Funnel by Olist: https://www.kaggle.com/datasets/olistbr/marketing-funnel-olist

Place these six files in `data/raw/`:
- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_products_dataset.csv`
- `olist_customers_dataset.csv`
- `product_category_name_translation.csv`
- `olist_closed_deals_dataset.csv`

## 2. Clone & prepare (Mac)
```bash
cd "$HOME/Herd/big data"
git clone https://github.com/USERNAME/BigData-Proyek.git  # replace USERNAME
cd BigData-Proyek
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## 3. Clone & prepare (Windows PowerShell)
```powershell
git clone https://github.com/USERNAME/BigData-Proyek.git
cd BigData-Proyek
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```
If PowerShell blocks the activation script, use `cmd.exe` with `.venv\Scripts\activate.bat` or consult your institution's shell policy. Paths are relative to the repository root; no Herd installation needed on Windows.

## 4. Execute end-to-end from project root
```bash
python src/etl/extract.py
python src/etl/transform.py
python src/etl/clean.py
python src/etl/transform_features.py
python src/etl/partition.py
```
The first script is an extract smoke test; `transform.py` reads the source data again and performs the integration. `clean.py` filters and validates completed sales; `transform_features.py` selects analytical fields; `partition.py` performs deterministic chronological order-level splitting.

## 5. Handover products
- Hadoop/HDFS/Hive input: `data/processed/historical_sales.csv`
- Spark simulator input: `data/processed/replay_sales.csv`
- Reconciliation evidence: `outputs/quality/partition_report.json`
- Data definitions: `docs/data_contract.md`
- Quality test evidence: `docs/data_quality_testing.md`

## 6. Acceptance checklist
- [ ] The two output CSVs exist and contain the same 15 columns.
- [ ] `partition_report.json` status is `PASS`.
- [ ] All 110,197 Phase 4 rows are accounted for (if the unchanged Phase 4 dataset is used).
- [ ] No order ID is in both partitions.
- [ ] Revenue of partitions sums to the Phase 4 revenue exactly to the cent.
- [ ] Member 2 can load `historical_sales.csv` into HDFS / Hive.
- [ ] Member 3 can replay `replay_sales.csv` into Spark.
- [ ] Both teammates acknowledge the definitions of revenue, order count, and timestamps.

## 7. Troubleshooting
- `clean_sales.csv` missing: rerun Phases 3–4.
- `pandas` missing: activate `.venv`, install `requirements.txt`.
- CSV files missing in `data/raw`: download and extract the listed Kaggle data (never commit bulk raw files).
- Wrong totals: inspect `outputs/quality/cleaning_report.json` and `partition_report.json`, and do not round revenue before aggregation.
- Spark reader error: provide explicit schema, treat boolean-compatible strings as booleans, and ensure each input file appears atomically.
- Different output counts across OS: confirm identical CSV input and package versions.

## 8. Ownership
Member 1 owns the ETL source, schema, and source-data quality; Member 2 owns Hadoop/Hive consumption and batch metrics; Member 3 owns Spark streaming and replay; Member 4 owns the serving layer and integration tests. Changes to the shared 15-column contract require an agreed change before merging.
