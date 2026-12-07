# RetailPulse

**Historical & Near Real-Time Retail Sales Intelligence Using Lambda Architecture**

> UAS Big Data · 4 anggota · Periode pengembangan: 19 November–15 Desember 2026  
> **Status:** Dalam pengembangan. Saat ini tahap awal meliputi setup repository, akuisisi dataset, dan eksplorasi data. Fitur lain di bawah merupakan target implementasi, bukan klaim sudah selesai.

## 1. Tentang proyek

RetailPulse merupakan proyek analisis penjualan retail berbasis Big Data yang menggabungkan pengolahan data historis (batch) dan simulasi transaksi masuk secara bertahap (streaming). Studi kasus menggunakan dataset Olist dari Kaggle.

Permasalahan yang ditangani: data retail tersebar di beberapa tabel/sumber, berpotensi mengandung data yang tidak valid, dan perlu diolah menjadi ringkasan penjualan yang dapat digunakan dalam pengambilan keputusan.

**Target hasil:** pipeline ETL yang dapat diulang, data historis pada HDFS, agregasi batch menggunakan Hadoop MapReduce, simulasi streaming menggunakan Apache Spark, serta visualisasi hasil (target tambahan proyek).

## 2. Cakupan dan kriteria

| Kriteria | Rencana implementasi | PIC |
| --- | --- | --- |
| Extraction dari 2 sumber | Brazilian E-Commerce Public Dataset + Marketing Funnel by Olist | Member 1 |
| Transformation / cleaning | Missing values, duplikasi, format tanggal, validasi transaksi | Member 1 |
| Augmented data | `sales_month`, kategori terjemahan, `business_segment` | Member 1 |
| Dimensional reduction | Feature selection untuk kebutuhan analitik | Member 1 |
| Loading / repository | HDFS | Member 2, input disediakan Member 1 |
| Batch processing | Hadoop MapReduce | Member 2 |
| Streaming processing | Spark Structured Streaming dengan replay event historis | Member 3 |
| Data bermasalah + penanganan | Test case data corruption dan quality report | Member 1; diuji bersama |
| >500 record | Validasi jumlah record pada hasil ETL | Member 1 |
| Laporan | Kode, diagram arsitektur, spesifikasi data, algoritma, hasil pengujian | Semua |

**Pilihan arsitektur:** Lambda Architecture karena terdapat jalur batch dan streaming. Materi Apache Hive, Parquet, dan PySpark RDD dapat dipakai sebagai pendukung ketika berguna, tanpa menggeser kriteria utama.

## 3. Tim dan ownership

| Anggota | Area | Deliverables utama |
| --- | --- | --- |
| Member 1 — Data Engineer | Sumber data, eksplorasi, ETL, kualitas data | `src/etl/`, `data/processed/` (lokal), data dictionary, quality report |
| Member 2 — Hadoop & Hive Engineer | HDFS dan batch MapReduce; Hive jika dipakai | `src/batch/`, skrip HDFS, hasil batch, dokumentasi algoritma |
| Member 3 — Spark Engineer | Simulator transaksi dan Spark streaming | `src/streaming/`, event schema, hasil streaming, dokumentasi |
| Member 4 — BI & Integration Engineer | Dashboard, adapter data, integrasi dan pengujian end-to-end | `src/dashboard/`, testing integrasi, diagram arsitektur |

Setiap anggota juga menulis dokumentasi dan menguji modulnya. Integrasi, validasi metrik dan finalisasi laporan dilakukan bersama.

## 4. Dataset

Unduh **secara manual** dari Kaggle (tidak perlu API Key pada tahap awal):

1. [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
2. [Marketing Funnel by Olist](https://www.kaggle.com/datasets/olistbr/marketing-funnel-olist)

Setelah ekstraksi ZIP, simpan **hanya enam file** berikut di `data/raw/`:

```text
data/raw/
├── olist_orders_dataset.csv
├── olist_order_items_dataset.csv
├── olist_products_dataset.csv
├── olist_customers_dataset.csv
├── product_category_name_translation.csv
└── olist_closed_deals_dataset.csv
```

**Jangan commit dataset mentah ke GitHub.** File asli bisa diunduh dari sumber yang sama. Folder `data/raw/` dan `data/processed/` diabaikan Git. Jika membutuhkan data untuk tes, gunakan contoh kecil yang tidak sensitif pada `data/samples/`.

**Relasi utama:** `order_items.order_id → orders.order_id`, `order_items.product_id → products.product_id`, `orders.customer_id → customers.customer_id`, `order_items.seller_id → closed_deals.seller_id` (cek keunikan dan match rate sebelum join), serta kategori produk ke tabel terjemahan. Grain data hasil ETL: **satu baris per `order_id` + `order_item_id`**. Tidak semua `order_id` yang berulang adalah duplikasi.

## 5. Persyaratan lokal

- Git dan akun GitHub yang memiliki akses ke repository kelompok.
- Python **3.11 atau 3.12**; kelompok harus menyepakati satu versi yang digunakan bersama.
- VS Code atau editor Python lain.
- Dependensi awal: `pandas`, `numpy`, `pyarrow`, `jupyter`, `pytest`.
- Hadoop, Hive, Spark, Docker: **belum diperlukan untuk menjalankan eksplorasi Member 1**; environment modul lain didokumentasikan menyusul setelah diverifikasi anggota terkait.
- Spark (Member 3), sudah diverifikasi: WSL 2 Ubuntu 24.04, OpenJDK 11 atau 21, Python 3.12, **PySpark 3.5.6 dari pip** (`infra/spark/requirements-spark.txt`). Jangan arahkan `SPARK_HOME` ke instalasi Spark versi lain; lihat [docs/stream_processing.md](docs/stream_processing.md).

Proyek dapat dikerjakan dari macOS maupun Windows; gunakan `pathlib` untuk lokasi file dan jangan commit `.venv` atau konfigurasi lokal.

## 6. Quick start: macOS

```bash
cd "$HOME/Herd/big data/BigData-Proyek"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Unduh enam CSV (lihat Bagian 4), kemudian:

```bash
python src/etl/explore.py
```

Jika `explore.py` belum tersedia atau belum di-merge, ambil versi terbaru dari branch `main` atau branch Member 1 sesuai progres tim.

## 7. Quick start: Windows PowerShell

Clone repository pada lokasi pilihan sendiri, misalnya `Documents\BigData-Proyek`. **Tidak perlu membuat folder Herd.**

```powershell
cd "$HOME\Documents\BigData-Proyek"
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Bila `py -3.11` tidak tersedia, periksa instalasi Python dengan `py --list` atau `python --version` dan samakan versinya dengan tim. Jika PowerShell memblokir aktivasi, gunakan Command Prompt (`.venv\Scripts\activate.bat`) atau sesuaikan kebijakan eksekusi sesuai kebijakan perangkat.

Setelah menempatkan enam CSV di `data\raw\`:

```powershell
python src/etl/explore.py
```

## 7a. Menjalankan modul Spark (Member 3, WSL/Linux)

```bash
python3 -m venv ~/venvs/retailpulse
~/venvs/retailpulse/bin/pip install -r infra/spark/requirements-spark.txt

bash infra/spark/run_rdd.sh                  # validasi RDD vs ETL & Hadoop
bash infra/spark/run_stream.sh --reset       # terminal 1: Structured Streaming
bash infra/spark/run_producer.sh             # terminal 2: replay ±500 item
bash infra/spark/run_tests.sh                # tes Member 3
```

Output live untuk dashboard ditulis ke `outputs/streaming/`. Detail algoritma, kontrak output, dan bukti pengujian: [docs/stream_processing.md](docs/stream_processing.md).

## 8. Struktur repository (target)

```text
BigData-Proyek/
├── data/
│   ├── raw/                 # CSV asli, tidak di-commit
│   ├── processed/           # hasil ETL, tidak di-commit
│   └── samples/             # sampel kecil untuk pengujian
├── src/
│   ├── etl/                 # Member 1
│   ├── batch/               # Member 2
│   ├── streaming/           # Member 3
│   └── dashboard/           # Member 4
├── tests/
├── docs/
│   ├── etl.md
│   ├── data_dictionary.md
│   └── architecture.md
├── requirements.txt
├── .gitignore
└── README.md
```

Struktur tersebut adalah target; beberapa folder/file baru muncul setelah modul selesai dikembangkan.

## 9. Alur pemrosesan data (target)

```text
Kaggle dataset A + Kaggle dataset B
            |
     Python extraction
            |
  Cleaning + validation + join
            |
Augmentation + feature selection
            |
   Clean sales item-level data
       /              \
Historical partition   Replay partition
       |                   |
      HDFS            Python producer
       |                   |
Hadoop MapReduce     Spark Structured Streaming
       |                   |
Batch metrics          Live metrics
       \                   /
          Serving / dashboard
```

Partisi historis vs replay dibuat berdasarkan **urutan waktu dan unit pesanan**, sehingga satu pesanan tidak terpecah. Pembagian awal 80:20 hanya rancangan simulasi dan perlu dicatat dalam laporan. Metrik historis dan live tidak dijumlahkan begitu saja bila periode datanya berbeda.

## 10. Definisi metrik

- **Revenue:** jumlah `price` dari item pada pesanan dengan status `delivered`, tidak termasuk ongkos kirim (BRL).
- **Total orders:** jumlah `order_id` unik.
- **Items sold:** jumlah baris item pesanan setelah validasi grain.
- **Average order value:** `revenue / total_orders`.
- **Monthly/category/region performance:** agregasi revenue berdasarkan bulan, kategori produk, atau negara bagian pelanggan.

Metrik ini merupakan keputusan proyek yang harus konsisten di ETL, batch, streaming dan dashboard. Sebelum memakai seller segment, periksa apakah tabel `closed_deals` punya lebih dari satu baris untuk setiap `seller_id` supaya join tidak menggandakan revenue.

## 11. Prosedur kerja Git (branch permanen per anggota)

Branch:

- `main` — kode terintegrasi
- `member-1` — ETL
- `member-2` — Hadoop/Hive
- `member-3` — Spark
- `member-4` — BI/integrasi

Setiap mulai sesi kerja di branch milik sendiri:

```bash
git switch member-1          # sesuaikan dengan anggota
git fetch origin
git merge origin/main
```

Saat selesai satu unit pekerjaan:

```bash
git status
git add src/etl docs/etl.md   # sesuaikan file yang diubah
git commit -m "feat(etl): describe change"
git push origin member-1
```

Buat Pull Request `member-1 → main`, lakukan review, lalu merge. **Jangan hapus branch anggota.** Setelah merge, sinkronkan lagi dengan `main` sebelum melanjutkan pekerjaan. Hindari mengedit file yang sama secara bersamaan tanpa koordinasi.

## 12. Roadmap

| Periode | Sasaran |
| --- | --- |
| 19–23 Nov | Setup repo, dataset, arsitektur, environment dan kontrak data |
| 24–29 Nov | ETL, Hadoop dasar, Spark dasar, dashboard dengan mock data |
| 30 Nov–5 Des | Pengembangan modul utama + validation |
| 6–10 Des | Integrasi end-to-end dan perbaikan bug |
| 11–13 Des | Pengujian, laporan, dan persiapan demo |
| 14–15 Des | Final review dan pengumpulan |

**15 Desember adalah target kerja tim**. Mengikuti arahan dosen, batas pengumpulan resmi adalah hari UAS.

## 13. Perkembangan implementasi

| Modul | Status saat README awal disusun |
| --- | --- |
| Dataset acquisition & `explore.py` | Awal eksplorasi — perlu diverifikasi lewat commit dan output lokal |
| ETL cleaning/integration | Planned |
| HDFS dan Hadoop | Planned |
| Spark streaming + RDD validation | Selesai dan teruji (13 tes lulus; full replay 21.897 item cocok dengan ETL; RDD cocok dengan Hadoop 74/74 kategori) — [docs/stream_processing.md](docs/stream_processing.md) |
| Dashboard | Planned |
| End-to-end testing | Planned |

Perbarui tabel status ini hanya berdasarkan implementasi yang sudah berhasil dijalankan dan diuji.

## 14. Troubleshooting

**`FileNotFoundError`:** pastikan enam CSV tersedia di `data/raw/`, namanya persis sama, dan menjalankan perintah dari root proyek. **Jangan ubah kode menjadi absolute path spesifik laptop.**

**`ModuleNotFoundError: pandas`:** aktifkan virtual environment yang benar, lalu jalankan `python -m pip install -r requirements.txt`.

**`python: command not found` di macOS:** aktifkan `.venv`, atau cek instalasi dengan `python3 --version`.

**CSV ikut masuk Git:** hentikan sebelum commit; cek `.gitignore` dan gunakan `git status`. Bila sudah di-stage, gunakan `git restore --staged data/raw/<filename>`.

**Conflict saat merge:** cek file yang konflik menggunakan `git status`, selesaikan, uji lagi, lalu commit merge. Jangan gunakan `git push --force` ke branch kelompok.

## 15. Dokumentasi dan pengumpulan

Dokumentasi akhir mencakup source code, diagram arsitektur, spesifikasi data, algoritma processing, penanganan data bermasalah, hasil pengujian, dan cara menjalankan sistem.

Instruksi pada PPT dosen:

- Email: `joan@istts.ac.id`
- Subject: `BIGDATA_UAS_2026_GASAL`
- Body: NRP dan nama seluruh anggota
- Attachment: tautan Google Drive pengumpulan
- Deadline resmi: hari UAS

## Referensi dataset

- [Olist — Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- [Olist — Marketing Funnel](https://www.kaggle.com/datasets/olistbr/marketing-funnel-olist)

---

**Catatan kolaborasi:** README ini adalah dokumentasi hidup. Setiap anggota memperbarui bagian terkait setelah fitur yang dikerjakannya benar-benar berjalan.
