# RetailPulse — Historical Batch Processing

## 1. Overview

Historical batch processing merupakan bagian dari Lambda Architecture pada proyek RetailPulse yang bertugas mengolah data penjualan historis menggunakan Apache Hadoop. Data yang digunakan merupakan hasil ETL dan partitioning dari Member 1, yaitu historical_sales.csv.

Data historis disimpan pada Hadoop Distributed File System (HDFS), kemudian diproses menggunakan Java MapReduce untuk menghasilkan informasi penjualan yang dapat digunakan pada dashboard.

## 2. Technology Stack

- Java
- Apache Maven
- Apache Hadoop 3.4.2
- Hadoop Distributed File System (HDFS)
- Hadoop MapReduce
- YARN
- Docker dan Docker Compose
- Apache Commons CSV
- Gson

## 3. Hadoop Architecture

Hadoop dijalankan menggunakan Docker dengan empat service utama:

- NameNode: mengelola metadata dan lokasi blok data pada HDFS.
- DataNode: menyimpan blok data.
- ResourceManager: mengelola resource dan penjadwalan aplikasi.
- NodeManager: menjalankan task yang dialokasikan oleh YARN.

Environment menggunakan satu DataNode dan satu NodeManager dengan replication factor sebesar 1 untuk kebutuhan development lokal.

## 4. Input Dataset

Dataset yang digunakan:

`data/processed/historical_sales.csv`

Dataset dimasukkan ke HDFS melalui load_hdfs.sh dengan lokasi:

`/retailpulse/input/historical_sales.csv`

Dataset memiliki 15 kolom dengan grain satu baris untuk setiap kombinasi order_id dan order_item_id.

Revenue dihitung berdasarkan kolom price dalam mata uang BRL, tidak termasuk biaya pengiriman. Transaksi yang diproses merupakan transaksi dengan status delivered.

## 5. Batch Processing Algorithm

Batch processing menggunakan dua MapReduce Job.

### Job 1 — Sales Aggregation

SalesMapper membaca setiap record menggunakan CsvParser dan menghasilkan pasangan key-value untuk:

- Total revenue
- Items sold
- Monthly revenue
- Category revenue
- Regional revenue

Harga produk dikonversi menjadi satuan sen menggunakan BigDecimal untuk menghindari kesalahan floating-point.

SalesReducer menjumlahkan setiap value berdasarkan key yang sama. Combiner digunakan untuk mengurangi jumlah data yang dikirim pada proses Shuffle and Sort.

### Job 2 — Distinct Order Aggregation

OrderMapper menghasilkan pasangan key-value berdasarkan order_id.

Hadoop mengelompokkan order_id yang sama melalui proses Shuffle and Sort. OrderReducer menghitung setiap order_id unik sebanyak satu kali menggunakan Hadoop Counter.

Average Order Value dihitung dengan membagi total revenue dengan jumlah pesanan unik, kemudian dibulatkan menjadi dua angka desimal.

## 6. Output Processing

Hasil MapReduce disimpan pada HDFS:

- /retailpulse/output/sales/
- /retailpulse/output/orders/

Hasil tersebut diambil menggunakan export_results.sh dan dikonversi menjadi JSON melalui MetricsExporter.java.

Output lokal:

- outputs/batch/sales_metrics.tsv
- outputs/batch/order_metrics.tsv
- outputs/batch/historical_metrics.json

## 7. Data Validation

MetricsValidator.java membandingkan hasil batch processing dengan partition_report.json dari Member 1.

Validasi mencakup total revenue, items sold, total orders, Average Order Value, serta konsistensi total agregasi revenue berdasarkan bulan, kategori, dan wilayah.

Target validasi berdasarkan dataset historis yang diberikan:

| Metric | Expected Result |
|---|---:|
| Total Revenue | 10,547,396.01 BRL |
| Items Sold | 88,300 |
| Total Orders | 77,182 |
| Average Order Value | 136.66 BRL |

Hasil pengujian aktual disimpan pada:

`outputs/batch/validation_report.json`

## 8. Running the Batch Pipeline

Jalankan perintah berikut dari folder src/batch:

```bash
docker compose up -d
mvn clean package
docker compose exec namenode bash /workspace/src/batch/scripts/run_pipeline.sh
```

Hadoop Web Interface:

- HDFS NameNode: http://localhost:9870
- YARN ResourceManager: http://localhost:8088

## 9. Limitations

Environment Hadoop menggunakan cluster lokal untuk kebutuhan development dan demonstrasi. Implementasi ini belum ditujukan untuk production deployment.

Batch processing hanya mencakup historical subset. Data replay yang digunakan Spark Structured Streaming tidak termasuk dalam hasil batch processing ini.

Validasi agregasi memeriksa kesesuaian total revenue dan konsistensi antar kelompok, bukan validasi independen terhadap setiap kelompok revenue.