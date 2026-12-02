# User Guide — Member 4 dashboard

## Setup Windows (PowerShell, dari root repo)

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-member4.txt
python -m streamlit run src/dashboard/app.py
```

Jika aktivasi venv diblokir PowerShell, gunakan tanpa aktivasi:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-member4.txt
.\.venv\Scripts\python.exe -m streamlit run src/dashboard/app.py
```

Buka alamat local yang ditampilkan CLI (umumnya `http://localhost:8501`). Di sidebar aktifkan `Mock sintetis` agar dashboard muncul dengan data **sintetis**.

## Uji

```powershell
python -m pytest -q tests/test_member4_contract.py tests/test_member4_bryan.py
```

## Integrasi file nyata

**M1 → Member 4:** `data/processed/data_quality_report.json` dengan field `input_rows, valid_rows, rejected_rows, duplicate_removed, excluded_rows, join_coverage`.

**M2 → Member 4:** `outputs/batch/sales_summary.json` serta `category_sales.csv, monthly_sales.csv, regional_sales.csv, product_sales.csv, seller_segment_sales.csv`. File CSV harus punya kolom dimensi, `revenue_cents, items_sold`; JSON summary punya `revenue_cents, total_orders, items_sold, aov_cents`.

**M3 → Member 4:** `outputs/streaming/live_metrics.json, trending_categories.json, window_metrics.json`. Summary perlu `revenue_cents, items_received, updated_at`. Category record punya `category, revenue_cents, items_received`; window record punya `window_start, window_end, items_received`. Karena PDF tidak menentukan bentuk *outer* JSON, fixture dan adapter menggunakan `{ "categories": [...] }` dan `{ "windows": [...] }` atau array JSON langsung. **Samakan keputusan ini dengan M3 sebelum integrasi.**

Setelah data benar tersedia, nonaktifkan `Mock sintetis`. Jangan commit `data/processed/`, `outputs/`, `checkpoints/`, dataset Kaggle atau `.env` berisi kredensial.

## Skenario tes manual wajib

1. Buka semua halaman pada mode mock: KPI, grafik, dan kualitas harus muncul; label MOCK terlihat.
2. Mode actual tanpa file: harus tampil warning, bukan angka palsu atau crash.
3. Output hilang satu file: page lain tetap berjalan, file hilang terlihat jelas.
4. JSON/CSV rusak: tampil pesan error yang menyebut file.
5. M3 menjalankan replay: nilai item dan `updated_at` harus bergerak tanpa restart dashboard.
6. Restart Spark dengan checkpoint: event duplikat tidak boleh menaikkan revenue; buktikan bersama M3.
7. Bandingkan agregat dari output Hadoop/M1 (bukan raw) dengan dashboard dalam cents.

## Update V2: output Bryan

Pilih **Snapshot Bryan** untuk memakai salinan file yang diterima di `data/samples/member4_bryan/`. Snapshot bukan hasil run yang sedang berlangsung. Streaming dan ETL tetap membaca pipeline lokal. Pilih **Pipeline lokal** untuk membaca `outputs/batch/historical_metrics.json` serta `validation_report.json`. Bila path berbeda, set environment `RETAILPULSE_BATCH_DIR` sebelum menjalankan aplikasi. Format awal CSV/cents tetap didukung bila historical_metrics.json tidak ada; tidak mencampur agregat antarformat. Produk dan segmen belum ada di file Bryan, sehingga ditandai belum tersedia.
