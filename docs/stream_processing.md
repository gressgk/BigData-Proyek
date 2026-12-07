# RetailPulse — Spark Processing (Speed Layer & RDD Validation)

## 1. Ringkasan dan ownership

Member 3 — Spark Engineering. Ownership: `infra/spark/`, `src/streaming/`, `src/rdd/`, `tests/test_streaming.py`.

Modul ini mengerjakan dua hal pada Lambda Architecture RetailPulse:

1. **Speed layer** — replay transaksi dari partisi replay (20% order terbaru) sebagai file JSON yang datang bertahap, lalu diproses oleh **Spark Structured Streaming** menjadi metrik live untuk dashboard.
2. **Validasi statis dengan PySpark RDD** — menghitung ulang agregasi kategori dari data historis menggunakan RDD dan mencocokkannya dengan hasil Hadoop MapReduce (Member 2) sampai satuan cents.

RDD **tidak** dipakai sebagai streaming. Streaming hanya dikerjakan oleh `readStream`/`writeStream`.

## 2. Environment

| Komponen | Versi yang diuji |
|---|---|
| OS | WSL 2 — Ubuntu 24.04 |
| Java | OpenJDK 11.0.32 (`JAVA_HOME` di shell interaktif) dan OpenJDK 21.0.12 — keduanya lulus seluruh tes |
| Python | 3.12.3 (virtualenv `~/venvs/retailpulse`) |
| PySpark | 3.5.6 dari pip (membawa Spark 3.5.6 sendiri, mode `local[*]`) |
| pytest | 9.2.0 |

Catatan:

- Kode memakai `F.try_to_timestamp`, sehingga **minimal Spark 3.5**.
- Spark 3.5 resmi mendukung Java 8/11/17. `setup_env.sh` memakai `JAVA_HOME` yang sudah ada di shell (di laptop pengembang: Java 11) dan hanya memakai Java 21 bila `JAVA_HOME` kosong. Keduanya lulus seluruh tes.
- `infra/spark/setup_env.sh` sengaja melakukan `unset SPARK_HOME`. Jika `SPARK_HOME` menunjuk ke instalasi Spark lain (di laptop pengembang: `/usr/local/spark` versi 4.2.0), PySpark 3.5.6 gagal start karena versi sisi JVM dan sisi Python berbeda.

Setup sekali:

```bash
python3 -m venv ~/venvs/retailpulse
~/venvs/retailpulse/bin/pip install -r infra/spark/requirements-spark.txt
```

## 3. Arsitektur speed layer

```text
data/processed/replay_sales.csv   (dari Member 1, 21.897 item / 19.296 order)
        │
        ▼
src/streaming/producer.py
  urutkan purchase_timestamp → pilih order utuh → 10 item / file / 2 detik
  tulis stream_inbox/.staging/x.json → rename atomik → stream_inbox/x.json
        │
        ▼
src/streaming/stream_processor.py  (Spark Structured Streaming)
  readStream.schema(EVENT_SCHEMA).json(stream_inbox)
  validate_events → VALID / alasan penolakan
        ├── Query 2: event invalid  → outputs/streaming/rejected_events/ (JSON)
        └── dropDuplicates(event_id)
            Query 1: event unik     → outputs/streaming/accepted_events/ (Parquet)
                    │
                    ▼  readStream.parquet(accepted_events)
            Query 3: groupBy(category), complete → foreachBatch
                     → live_metrics.json + trending_categories.json
            Query 4: window(event_time, 30 detik), complete → foreachBatch
                     → window_metrics.json
        │
        ▼
outputs/streaming/*.json  →  dashboard Member 4 (src/dashboard/data_adapter.py)
```

Setiap query memiliki checkpoint terpisah: `checkpoints/streaming/{deduplication,rejected,categories,windows}`.

Pemisahan dedup (Query 1) dan agregasi (Query 3–4) melalui Parquet dilakukan agar:

- satu state dedup dipakai bersama oleh kedua agregasi;
- event yang diterima tersimpan sebagai jejak audit (dapat dihitung ulang dan diperiksa).

## 4. Producer (`src/streaming/producer.py`)

Algoritma:

1. Baca `replay_sales.csv` dan urutkan berdasarkan `(purchase_timestamp, order_id, order_item_id)`.
2. `--limit N` memilih order **utuh** dari yang paling awal sampai jumlah item ≥ N (item satu order tidak dipecah). `--limit 0` berarti seluruh replay.
3. Kelompokkan per `--batch-size` item (default 10). Setiap kelompok menjadi satu file JSON Lines.
4. File ditulis dulu ke `stream_inbox/.staging/`, lalu di-*rename* ke `stream_inbox/`. Rename pada filesystem yang sama bersifat atomik, sehingga Spark tidak pernah membaca file setengah jadi.
5. Tunggu `--interval` detik (default 2) sebelum file berikutnya.

Aturan event:

- `event_id = order_id:order_item_id`, stabil: replay ulang menghasilkan ID yang sama, sehingga dedup bisa bekerja.
- `event_time` = waktu simulasi kedatangan (UTC, milidetik), sama untuk semua event dalam satu file.
- `purchase_timestamp` tetap waktu pembelian asli dan tidak diubah.
- Uang dikonversi ke integer cents dengan `Decimal` (`price_cents`, `freight_cents`, `gross_cents`), sehingga bebas error float.

Contoh event:

```json
{"event_id": "ORD-001:1", "order_id": "ORD-001", "order_item_id": 1,
 "product_id": "PRD-001", "seller_id": "SLR-001", "category": "electronics",
 "business_segment": "Unknown", "customer_state": "SP",
 "purchase_timestamp": "2018-05-26 18:51:09", "sales_month": "2018-05", "sales_hour": 18,
 "price_cents": 7499, "freight_cents": 1388, "gross_cents": 8887,
 "order_status": "delivered", "source_seller_matched": false,
 "event_time": "2026-11-30T14:00:05.000Z"}
```

Skema lengkap ada di `src/streaming/schema.py` (`EVENT_SCHEMA`), ditambah kolom `_corrupt_record` untuk menangkap JSON rusak.

## 5. Structured Streaming (`src/streaming/stream_processor.py`, `aggregation.py`)

### 5.1 Validasi

Setiap event diberi `validation_status`. Aturan dicek berurutan; aturan pertama yang gagal menjadi alasan penolakan.

| Status | Kondisi |
|---|---|
| `MALFORMED_JSON_OR_TYPE` | baris JSON rusak atau tipe tidak cocok dengan skema |
| `MISSING_ID` | `event_id`, `order_id`, `product_id`, atau `seller_id` kosong |
| `INVALID_ITEM_ID` | `order_item_id` null atau ≤ 0 |
| `INVALID_EVENT_ID` | `event_id` ≠ `order_id:order_item_id` |
| `INVALID_PRICE` | `price_cents` null atau negatif |
| `MISSING_CATEGORY` | kategori kosong |
| `INVALID_PURCHASE_TIMESTAMP` | `purchase_timestamp` bukan `yyyy-MM-dd HH:mm:ss` |
| `INVALID_EVENT_TIME` | `event_time` null |
| `INVALID_ORDER_STATUS` | status bukan `delivered` |

Event invalid tidak dibuang diam-diam. Event tersebut ditulis ke `outputs/streaming/rejected_events/` beserta alasannya.

### 5.2 Deduplikasi

`dropDuplicates(["event_id"])` tanpa watermark: event pertama diteruskan, dan kemunculan berikutnya diabaikan, termasuk yang datang di file lain atau setelah restart, karena state dedup disimpan di checkpoint.

**Batasan:** tanpa watermark, state berisi semua `event_id` yang pernah dilihat dan terus membesar. Untuk replay terbatas (maksimal 21.897 event) ini aman. Untuk aliran tanpa batas, gunakan `withWatermark(...)` + `dropDuplicatesWithinWatermark` dengan konsekuensi duplikat yang sangat terlambat bisa lolos.

### 5.3 Agregasi

- **Kategori (cumulative):** `groupBy(category)` → `SUM(price_cents) AS revenue_cents`, `COUNT(*) AS items_received`. Freight tidak termasuk (sesuai definisi KPI).
- **Live summary:** total `revenue_cents` dan `items_received` dari semua kategori, ditambah `updated_at`.
- **Window:** `groupBy(window(event_time, "30 seconds"))` → `items_received` per window. Window memakai `event_time` (waktu kedatangan simulasi), bukan waktu pembelian asli.

Kedua agregasi memakai output mode `complete`, sehingga setiap micro-batch menghasilkan tabel hasil lengkap. `foreachBatch` menulis tabel itu ke file sementara lalu `replace()` ke nama final. Snapshot JSON **menggantikan** versi lama dan tidak ditambahkan, sehingga total kumulatif tidak terhitung berulang.

### 5.4 Checkpoint, restart, dan shutdown

- Spark mencatat file inbox yang sudah dibaca (`sources/`), offset per batch (`offsets/`, `commits/`), dan state dedup/agregasi (`state/`). Saat di-restart dengan checkpoint dan inbox yang sama, file lama tidak dibaca ulang dan total melanjutkan dari state terakhir.
- Ctrl+C / SIGTERM hanya memasang flag. Loop utama memanggil `awaitAnyTermination(timeout=1)`, lalu menghentikan query secara berurutan. Ini mencegah `KeyboardInterrupt` memutus koneksi Python–JVM (Py4J) di tengah panggilan.
- Untuk memulai replay dari nol, gunakan `bash infra/spark/run_stream.sh --reset`. Opsi ini menghapus inbox, checkpoint, dan output run default saja.

## 6. Validasi RDD (`src/rdd/rdd_validation.py`)

Algoritma:

1. `sc.textFile(historical_sales.csv)` → RDD baris teks (2 partisi awal, `minPartitions` default).
2. Ambil header dengan `first()`, lalu `filter` untuk membuang header/baris kosong, dan `map(parse_row)` yang menghasilkan `(order_id, category, price_cents)`. Parsing memakai modul `csv` agar kategori yang mengandung koma tetap benar.
3. `repartition(4).cache()`.
4. Actions: `count()` (item), `map(order_id).distinct().count()` (order unik), `map(price_cents).sum()` (revenue), `take(5)` (contoh data).
5. `map → (category, (price_cents, 1))` → `reduceByKey` → `(category, (revenue_cents, items))`, lalu `cache()`.
6. `takeOrdered(10)` untuk top kategori dan `saveAsTextFile(outputs/rdd/category_sales_<run_id>)`.
7. Validasi:
   - terhadap `outputs/quality/partition_report.json` (Member 1): total item, order, dan revenue;
   - terhadap `outputs/batch/historical_metrics.json` (Member 2, Hadoop MapReduce): total revenue, items sold, total orders, himpunan kategori, dan **revenue setiap kategori sampai cents**.
8. Hasil disimpan ke `outputs/rdd/rdd_validation_report.json`. Jika ada yang tidak cocok, status menjadi `FAIL` dan script keluar dengan error.

Partisi, cache, dan shuffle:

| Operasi | Shuffle? | Alasan |
|---|---|---|
| `filter`, `map` | Tidak | transformasi *narrow*, diproses di partisi yang sama |
| `repartition(4)` | Ya (penuh) | menyebar data ke 4 partisi agar paralelisme seimbang |
| `distinct()` | Ya | `order_id` yang sama dari partisi berbeda harus bertemu untuk dihitung satu kali |
| `reduceByKey` | Ya | kategori yang sama dari semua partisi harus dikumpulkan. Ada *map-side combine*, sehingga yang dikirim hanya subtotal per partisi, bukan setiap baris (setara combiner di MapReduce Member 2) |

`cache()` dipakai karena `sales_rdd` dipakai oleh 4 action dan `category_rdd` oleh 4 action (`count`, `takeOrdered`, `collect`, `saveAsTextFile`). Tanpa cache, CSV dibaca dan di-parse ulang untuk setiap action.

Jika file Hadoop belum ada, pembandingan dengan Hadoop berstatus `SKIPPED` (tidak gagal). Gunakan `--require-hadoop` agar wajib, atau `--hadoop-metrics <path>` untuk menunjuk file lain.

## 7. Cara menjalankan

Semua perintah dijalankan di WSL dari root repository. Script `infra/spark/*.sh` otomatis memanggil `setup_env.sh`.

```bash
# Validasi RDD (butuh data/processed/historical_sales.csv dan outputs/quality/partition_report.json)
bash infra/spark/run_rdd.sh
# bila output Hadoop belum ada di outputs/batch/, gunakan snapshot Member 2:
bash infra/spark/run_rdd.sh --hadoop-metrics data/samples/member4_bryan/historical_metrics.json --require-hadoop

# Terminal 1 — stream processor (biarkan berjalan)
bash infra/spark/run_stream.sh --reset      # --reset hanya untuk mulai dari nol

# Terminal 2 — producer
bash infra/spark/run_producer.sh                              # demo ±500 item
bash infra/spark/run_producer.sh --limit 0 --interval 0.5     # seluruh replay

# Demo: kirim file duplikat / event invalid (total live tidak boleh berubah)
bash infra/spark/demo_inject.sh duplicate
bash infra/spark/demo_inject.sh invalid

# Terminal 3 — dashboard (Member 4), membaca outputs/streaming/
python -m streamlit run src/dashboard/app.py

# Tes
bash infra/spark/run_tests.sh
```

Hentikan stream processor dengan Ctrl+C. Untuk uji restart, jalankan lagi `run_stream.sh` **tanpa** `--reset`.

## 8. Kontrak output untuk Member 4

Lokasi default: `outputs/streaming/` (sama dengan default `RETAILPULSE_STREAM_DIR` pada `data_adapter.py`).

| File | Bentuk | Field |
|---|---|---|
| `live_metrics.json` | object | `revenue_cents` (int), `items_received` (int), `updated_at` (ISO 8601 UTC, `Z`) |
| `trending_categories.json` | **array JSON langsung**, urut revenue menurun | `category`, `revenue_cents`, `items_received` |
| `window_metrics.json` | **array JSON langsung**, urut `window_start` | `window_start`, `window_end` (ISO 8601 UTC), `items_received` |

Keputusan bentuk luar JSON (pertanyaan di `docs/member4/user_guide.md`): **array langsung**. Bentuk ini sudah didukung adapter Member 4. Semua uang dalam integer cents BRL tanpa freight. Nilai replay **tidak dijumlahkan** dengan nilai historis.

Terverifikasi: `DataAdapter().live_summary()`, `live_table("category")`, dan `live_table("window")` membaca output run nyata tanpa error.

## 9. Pengujian (`tests/test_streaming.py`)

| # | Tes | Membuktikan |
|---|---|---|
| 1 | `test_monetary_conversion` | konversi BRL → cents presisi |
| 2 | `test_complete_order_selection` | `--limit` tidak memecah order |
| 3 | `test_event_generation` | `event_id` stabil, tipe benar, `purchase_timestamp` asli dipertahankan |
| 4 | `test_atomic_json_writing` | file muncul utuh di inbox, staging kosong |
| 5 | `test_parse_row_uses_integer_cents` | parsing CSV RDD (kategori dengan koma, cents) |
| 6 | `test_hadoop_comparison_pass` | RDD = Hadoop → PASS |
| 7 | `test_hadoop_comparison_detects_one_cent_difference` | selisih 1 cent / kategori hilang → FAIL dengan detail |
| 8 | `test_event_validation` | setiap aturan validasi memberi status yang benar |
| 9 | `test_category_aggregation` | agregasi per kategori |
| 10 | `test_window_aggregation` | window 30 detik |
| 11 | `test_json_snapshot` | snapshot menimpa, tidak menambah |
| 12 | `test_new_files_duplicates_and_invalid_events` | pipeline streaming nyata: file baru diproses **tanpa restart**, file berisi duplikat tidak menambah sales, event invalid masuk `rejected_events` |
| 13 | `test_checkpoint_recovery_after_restart` | query dihentikan dan dijalankan lagi dengan checkpoint yang sama: file lama tidak dihitung ulang, duplikat dari sebelum restart tetap diabaikan |

Hasil terakhir (7 Desember 2026): **13 passed in 39.39s**.

## 10. Bukti hasil run

### 10.1 RDD vs ETL vs Hadoop (data historis penuh)

```text
Initial Partitions: 2      New Partitions: 4
Total Items: 88300         Total Orders: 77182
Total Categories: 74       Revenue BRL: R$ 10,547,396.01

VALIDATION VS ETL REPORT      total_items / total_orders / total_revenue: PASS
VALIDATION VS HADOOP MAPREDUCE
  total_revenue / items_sold / total_orders / category_set / category_revenue: PASS
  Categories matched: 74/74
[RDD VALIDATION PASS]
```

Pembanding Hadoop: snapshot `data/samples/member4_bryan/historical_metrics.json` dari Member 2. Karena validator Member 2 hanya memeriksa konsistensi total antar-kelompok (lihat `docs/batch.md` §9), pencocokan RDD ini menjadi **validasi independen untuk revenue setiap kategori**.

Top 3 kategori historis: `watches_gifts` R$ 900.636,87 · `health_beauty` R$ 887.102,24 · `bed_bath_table` R$ 828.084,10.

### 10.2 Full replay (seluruh partisi replay)

| Metrik | Streaming | Referensi `partition_report.json` |
|---|---:|---:|
| Item | 21.897 | `replay_rows` 21.897 |
| Revenue | 267.410.210 cents = R$ 2.674.102,10 | `replay_revenue_brl` 2.674.102,10 |
| File inbox | 219 | — |
| Kategori | 71 | — |
| Event ditolak | 0 | — |

### 10.3 Demo duplikat dan restart (500 item, output default untuk dashboard)

| Langkah | `revenue_cents` | `items_received` |
|---|---:|---:|
| Setelah producer selesai (50 file) | 6.978.412 | 500 |
| File pertama dikirim ulang dengan nama baru (duplikat) | 6.978.412 | 500 |
| Ctrl+C → `[STREAM PROCESSOR STOPPED]`, lalu restart tanpa reset | 6.978.412 | 500 |
| Duplikat dikirim lagi setelah restart | 6.978.412 | 500 |

Total producer: 500 item, 6.978.412 cents. Setelah duplikat masuk, `updated_at` tetap berubah (batch baru diproses), tetapi total tidak bertambah. Log tersimpan lokal di `outputs/streaming/evidence_logs/`.

## 11. Keterbatasan

- Replay adalah simulasi dari data historis, bukan transaksi real-time eksternal. Tidak memakai Kafka (sesuai scope).
- Berjalan di Spark mode lokal (satu mesin), bukan cluster.
- State dedup tanpa watermark terus membesar (lihat §5.2).
- `event_time` untuk satu file sama untuk semua event, sehingga window menghitung laju kedatangan file, bukan pola waktu pembelian asli.
- Hasil streaming dan historis disajikan terpisah dan tidak dijumlahkan.
