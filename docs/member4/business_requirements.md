# RetailPulse — Business Requirements (Member 4)

**Problem:** Informasi item pesanan, produk, wilayah, dan segmen seller tersebar di banyak tabel. Analisis historis saja tidak menunjukkan event baru; nilai penjualan harus dapat dilihat per dimensi.

**Tujuan:** Menyajikan hasil batch Hadoop dan replay Spark *secara terpisah* dengan Streamlit. Tidak ada fitur login, toko online, prediksi, rekomendasi, cloud, atau Kafka.

## KPI (kontrak tim dari Proyek.pdf, hlm. 7)

| KPI | Aturan | Sumber dashboard |
|---|---|---|
| Sales value | `sum(price_cents)/100` BRL; freight tidak termasuk | `sales_summary.json` |
| Orders | count distinct `order_id` | `sales_summary.json` |
| Items sold | count item unik | `sales_summary.json` |
| AOV | Sales/orders, jika orders > 0 | `sales_summary.json` |
| Breakdown | category, month, region, product, business_segment | CSV output Hadoop |
| Simulated live | revenue, items received, last update, trending category, 30-second windows | Spark JSON snapshots |
| ETL quality | input, valid, rejected, duplicates removed, excluded, join coverage | ETL quality report |

**Batasan interpretasi:** Historical dan live replay overlap secara sumber; jangan dijumlahkan. Data Olist historis BRL, bukan Rupiah, laba, atau net revenue. Snapshot Spark harus *replace*, bukan append-akumulasi ganda. Dashboard hanya membaca hasil backend; tidak menjalankan ETL / MapReduce / Spark sendiri.

## Definition of Done

1. Dengan `Mock sintetis`, semua halaman ter-render menggunakan fixture kecil dan diberi label MOCK.
2. Pada `Mode actual`, missing/broken output ditandai jelas; angka demo tidak menggantikan data aktual.
3. Setelah M2/M3/M1 menghasilkan output schema final, adapter membaca file hasil aktual tanpa mengubah bisnis logic.
4. Semua tes lolos; anggota lain bisa mengikuti panduan menjalankan dashboard.
