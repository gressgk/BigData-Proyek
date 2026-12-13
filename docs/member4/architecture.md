# RetailPulse — Lambda Architecture

```mermaid
flowchart TD
  A[Olist sales data] --> ETL[Member 1: ETL / clean / join / augmentation]
  B[Olist marketing data] --> ETL
  ETL --> H[Historical 80%: CSV to HDFS]
  ETL --> R[Replay 20%: event simulator]
  H --> MR[Member 2: Hadoop MapReduce / Hive validation]
  R --> SP[Member 3: Spark Structured Streaming / checkpoint]
  MR --> BC[Batch output CSV and JSON]
  SP --> SJ[Streaming snapshots JSON]
  ETL --> Q[Quality report JSON]
  BC --> AD[Member 4: Read-only adapters]
  SJ --> AD
  Q --> AD
  AD --> ST[Streamlit dashboard: Historical / Simulated live / Quality]
```

## Why Lambda, not Kappa?
Lambda memiliki **batch layer** untuk sejarah dan **speed layer** untuk event baru/replay; serving layer menampilkan hasil keduanya. Kappa menekankan satu stream processing path plus replay. Lambda dipilih sesuai rancangan karena penilaian meminta Hadoop MapReduce nyata untuk batch dan Spark streaming nyata untuk stream. Integrasi oleh Member 4 tidak mengganti kedua teknologi tersebut.

## Technical decisions

- Data bersih dipisah berdasarkan waktu/order; M1 owns schema dan split.
- Hadoop menulis agregat ke `outputs/batch/`, Member 2 owns files and accuracy.
- Spark menulis snapshot ke `outputs/streaming/`, Member 3 owns files and idempotency.
- Member 4 membaca file, validasi kolom/field, dan menampilkan grafik.
- **Output aktual** tidak disimpan di repository karena dihasilkan oleh pipeline (ETL, Hadoop, Spark) dan diabaikan Git.
