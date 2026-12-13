# RetailPulse

**Historical & Near Real-Time Retail Sales Intelligence Using Lambda Architecture**

UAS Big Data 2026 Gasal, kelompok 4 anggota. Data: dua publikasi Olist di Kaggle.

## 1. Tentang proyek

RetailPulse menyatukan dua sumber data retail, membersihkannya, menyimpan data historis di HDFS, menghitung KPI penjualan dengan Hadoop MapReduce, dan memantau transaksi simulasi dengan Spark Structured Streaming. Hasilnya ditampilkan di dashboard Streamlit.

Arsitektur Lambda dipilih karena kriteria meminta Hadoop untuk batch dan Spark untuk stream.

```text
Kaggle dataset A + B
        |
   ETL (Python)  ->  clean, join, augmentasi, feature selection, split 80:20
      /      \
Historis 80%   Replay 20%
    |              |
   HDFS        Producer JSON
    |              |
MapReduce      Spark Structured Streaming
    |              |
outputs/batch  outputs/streaming
      \          /
     Dashboard Streamlit
```

Diagram lengkap: [docs/member4/architecture.md](docs/member4/architecture.md).

## 2. Status

Seluruh modul sudah diimplementasikan. Ringkasan hasil pada data Olist asli:

| Tahap | Hasil |
| --- | --- |
| ETL | 112.650 baris input, 110.197 baris bersih, 2.453 dikecualikan (bukan delivered), 0 ditolak |
| Split | 88.300 baris historis (77.182 pesanan), 21.897 baris replay (19.296 pesanan), irisan pesanan 0 |
| Hadoop | Revenue historis BRL 10.547.396,01, validasi PASS |
| RDD | Cocok dengan Hadoop pada 74 dari 74 kategori sampai cents |
| Streaming | Replay penuh BRL 2.674.102,10 dari 21.897 item, duplikat tidak menambah total |

Revenue berarti nilai barang (kolom price) pada pesanan delivered, tanpa ongkos kirim, dalam BRL.

## 3. Persyaratan

- Python 3.11 atau 3.12
- Docker Desktop (Hadoop berjalan di container)
- Java 17 dan Maven (membangun jar MapReduce)
- Spark (Member 3): diuji di WSL 2 Ubuntu 24.04 dengan Python 3.12, OpenJDK 11 dan 21, PySpark 3.5.6 dari pip

Versi Hadoop: 3.4.2 (image apache/hadoop). Versi Spark: 3.5.6.

## 4. Dataset

Unduh manual dari Kaggle, ekstrak, lalu simpan enam file berikut di `data/raw/`:

1. [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce): olist_orders_dataset.csv, olist_order_items_dataset.csv, olist_products_dataset.csv, olist_customers_dataset.csv, product_category_name_translation.csv
2. [Marketing Funnel by Olist](https://www.kaggle.com/datasets/olistbr/marketing-funnel-olist): olist_closed_deals_dataset.csv

Dataset mentah tidak ikut repository. Detail sumber, jumlah baris, dan lisensi ada di [data/README.md](data/README.md).

## 5. Menjalankan sistem

Jalankan dari root repository, berurutan.

### 5.1 Setup Python

macOS atau Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt -r requirements-member4.txt
```

Windows PowerShell:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt -r requirements-member4.txt
```

### 5.2 ETL

```bash
python src/etl/extract.py
python src/etl/transform.py
python src/etl/clean.py
python src/etl/transform_features.py
python src/etl/partition.py
python src/etl/quality_report.py
```

Hasil: `data/processed/historical_sales.csv`, `data/processed/replay_sales.csv`, laporan di `outputs/quality/`, dan `data/processed/data_quality_report.json` untuk halaman Data Quality di dashboard.

### 5.3 Batch (Hadoop MapReduce)

```bash
cd src/batch
docker compose up -d
docker compose ps
mvn clean package
docker compose exec namenode bash /workspace/src/batch/scripts/run_pipeline.sh
cd ../..
```

Tunggu sekitar satu menit setelah `docker compose up` sampai NameNode siap (http://localhost:9870) sebelum menjalankan pipeline. Antarmuka YARN: http://localhost:8088.

Hasil: `outputs/batch/historical_metrics.json` dan `outputs/batch/validation_report.json` (status harus PASS).

Hentikan container setelah selesai:

```bash
cd src/batch
docker compose down
cd ../..
```

### 5.4 Spark (RDD dan Structured Streaming)

Script `infra/spark/*.sh` hanya berjalan di Linux atau WSL. Setup sekali:

```bash
python3 -m venv ~/venvs/retailpulse
~/venvs/retailpulse/bin/pip install -r infra/spark/requirements-spark.txt
```

Jalankan:

```bash
bash infra/spark/run_rdd.sh
bash infra/spark/run_stream.sh --reset
bash infra/spark/run_producer.sh
bash infra/spark/run_tests.sh
```

`run_stream.sh` dan `run_producer.sh` dijalankan di dua terminal berbeda. Stream processor dijalankan lebih dulu dan dibiarkan hidup. Demo duplikat dan data rusak:

```bash
bash infra/spark/demo_inject.sh duplicate
bash infra/spark/demo_inject.sh invalid
```

Total di `outputs/streaming/live_metrics.json` tidak boleh berubah setelah kedua perintah itu. Detail algoritma dan bukti: [docs/stream_processing.md](docs/stream_processing.md).

### 5.5 Dashboard

```bash
python -m streamlit run src/dashboard/app.py
```

Buka http://localhost:8501. Pilih mode **Pipeline lokal** untuk membaca output hasil run. Mode **Mock sintetis** hanya untuk uji tampilan dan berlabel MOCK.

## 6. Pengujian

```bash
python -m pytest -q tests
```

Pengujian Java (batch):

```bash
cd src/batch
mvn test
cd ../..
```

Dokumentasi pengujian kualitas data: [docs/data_quality_testing.md](docs/data_quality_testing.md).

## 7. Struktur repository

```text
BigData-Proyek/
├── data/
│   ├── raw/               dataset Kaggle, tidak di-commit
│   ├── processed/         hasil ETL, tidak di-commit
│   └── samples/           sampel kecil dan fixture
├── src/
│   ├── etl/               ekstraksi, cleaning, transformasi, split
│   ├── batch/             Hadoop MapReduce (Java), Docker, skrip HDFS
│   ├── rdd/               validasi PySpark RDD
│   ├── streaming/         producer dan Spark Structured Streaming
│   └── dashboard/         aplikasi Streamlit
├── infra/spark/           skrip menjalankan Spark
├── tests/                 pengujian Python
├── docs/                  dokumentasi per modul
├── requirements.txt
├── requirements-member4.txt
└── README.md
```

## 8. Definisi metrik

- **Revenue:** jumlah price pada pesanan delivered, tanpa ongkos kirim (BRL).
- **Orders:** jumlah order_id unik.
- **Items sold:** jumlah baris item pesanan.
- **Average order value:** revenue dibagi orders.
- **Kategori, bulan, wilayah:** agregasi revenue per dimensi tersebut.

Hasil historis dan hasil live (replay) ditampilkan terpisah dan tidak dijumlahkan.

## 9. Dokumentasi

| Dokumen | Isi |
| --- | --- |
| [docs/data_integration.md](docs/data_integration.md) | Ekstraksi dan join dua sumber |
| [docs/data_cleaning.md](docs/data_cleaning.md) | Cleaning, augmentasi, reduksi dimensi |
| [docs/data_quality_testing.md](docs/data_quality_testing.md) | Skenario data bermasalah |
| [docs/data_contract.md](docs/data_contract.md) | Kontrak data antarmodul |
| [docs/data_dictionary.md](docs/data_dictionary.md) | Kamus data |
| [docs/batch.md](docs/batch.md) | Algoritma MapReduce dan validasi |
| [docs/stream_processing.md](docs/stream_processing.md) | Algoritma RDD dan streaming |
| [docs/member4/](docs/member4/) | Arsitektur, kebutuhan bisnis, panduan dashboard |

## 10. Troubleshooting

- **`python: command not found` di macOS:** aktifkan venv dengan `source .venv/bin/activate`, atau pakai `python3`.
- **`docker: command not found`:** buka Docker Desktop dan tunggu statusnya Running, lalu buka terminal baru.
- **`Connection refused` ke namenode:** NameNode belum siap. Tunggu sekitar satu menit, cek `docker compose ps` dan `docker compose logs namenode`, lalu ulangi `run_pipeline.sh`.
- **`JAR file not found`:** jalankan `mvn clean package` di `src/batch`.
- **`FileNotFoundError` di ETL:** pastikan enam CSV ada di `data/raw/` dengan nama persis sama dan perintah dijalankan dari root repository.
- **Halaman dashboard menampilkan "File belum tersedia":** output modul terkait belum dihasilkan, jalankan tahap yang sesuai di Bagian 5.
- **CSV ikut masuk Git:** hentikan sebelum commit, cek `.gitignore`, lalu `git restore --staged data/raw/<nama-file>`.

## Referensi

- [Olist, Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- [Olist, Marketing Funnel by Olist](https://www.kaggle.com/datasets/olistbr/marketing-funnel-olist)
- [Apache Spark, Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)
