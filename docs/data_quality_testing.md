# RetailPulse — Phase 5: Data Corruption Simulation & Quality Validation

## 1. Objective
Membuktikan bahwa pipeline `clean.py` dan `transform_features.py` mampu mendeteksi dan menangani data bermasalah, tanpa merusak file sumber atau output dari Phase 4.

## 2. Data input & isolation
- Input: `data/processed/integrated_sales.csv` (hasil Phase 3).
- Pengujian menggunakan dua eksekusi pada **direktori sementara yang terisolasi**: baseline tanpa perubahan dan data yang ditambah 6 kasus uji.
- Output produksi `data/processed/clean_sales.csv` tidak ditimpa.
- File laporan: `outputs/quality/phase5_test_results.json`.

## 3. Test scenarios
| Test case | Injected issue | Expected outcome |
|---|---|---|
| TC-01 | `order_id` null | Reject; `missing_required_key` |
| TC-02 | `price = -99` | Reject; `invalid_price` |
| TC-03 | Invalid purchase timestamp | Reject; `invalid_purchase_date` |
| TC-04 | Existing order item duplicated | Reject duplicate; `duplicate_order_item_key` |
| TC-05 | Missing `freight_value` | Retain, replace with `0` |
| TC-06 | Both category labels missing | Retain, category becomes `Unknown` |

Semua baris simulasi berasal dari record yang berstatus `delivered`. Kasus ini sengaja ditambahkan untuk demonstrasi, bukan temuan korupsi asli pada dataset Kaggle.

## 4. Procedure
1. Pastikan Phase 3 dan Phase 4 sudah menghasilkan script yang diperlukan.
2. Jalankan `python tests/test_data_quality.py` dari root repository.
3. Script membandingkan pipeline baseline dengan pipeline yang diberi enam kasus simulasi.
4. Periksa pesan `ALL PHASE 5 TESTS PASSED` dan laporan JSON.
5. Dokumentasikan hasil pengujian dan screenshot terminal dalam laporan UAS.

## 5. Expected quantitative results
Dibanding baseline:
- Total input: **+6** record.
- Clean records: **+2** (kasus yang dapat diperbaiki).
- Rejected records: **+4** (3 invalid dan 1 duplikasi).
- Excluded non-delivered: **tidak berubah**.
- Missing freight imputation: **+1**.

Jumlah record final baseline dan nilai revenue lainnya harus dicatat dari hasil eksekusi aktual, bukan ditentukan sebelumnya.

## 6. Results

- **Execution date:** 22 November 2026
- **Baseline input records:** 112,650
- **Test input records:** 112,656
- **Baseline clean records:** 110,197
- **Test clean records:** 110,199
- **Baseline rejected records:** 0
- **Test rejected records:** 4
- **Count of passed checks:** All checks passed (individual check count not recorded in JSON)
- **Overall test status:** PASS
- **Report evidence / screenshot location:**
  - `outputs/quality/phase5_test_results.json`
  - `docs/evidence/phase5_test_pass.png` (screenshot to be saved)

### 6.1 Test Result Summary

| Validation Metric | Baseline | Corrupted Dataset | Difference |
|---|---:|---:|---:|
| Input records | 112,650 | 112,656 | +6 |
| Clean records | 110,197 | 110,199 | +2 |
| Rejected records | 0 | 4 | +4 |
| Excluded non-delivered records | 2,453 | 2,453 | 0 |
| Missing freight values imputed | 0 | 1 | +1 |

### 6.2 Scenario Validation Results

| Scenario | Expected Handling | Result |
|---|---|---|
| Missing `order_id` | Reject invalid record | PASS |
| Negative `price` | Reject invalid record | PASS |
| Invalid timestamp | Reject invalid record | PASS |
| Duplicate order item | Reject duplicate record | PASS |
| Missing freight value | Impute with 0 and retain record | PASS |
| Missing product category | Replace with `Unknown` and retain record | PASS |

### 6.3 Conclusion

The data quality testing process successfully validated all six simulated data corruption scenarios.

Four invalid or duplicate records were rejected, while two repairable records were retained after data cleaning and standardization.

The number of non-delivered records excluded from the dataset remained unchanged at 2,453 records, demonstrating consistency in the completed-sales filtering process.

All tests were executed in isolated temporary project directories, ensuring that the original datasets and outputs were not modified.

**Final Status: PASS — Data Quality Validation Completed.**

## 7. Caveats
- Data kategori yang hilang bukan alasan untuk membuang transaksi.
- `freight_value = 0` adalah keputusan imputasi untuk proyek ini; perlakukan sebagai nilai hasil perbaikan, bukan fakta sumber.
- Pengujian menggunakan pipeline Phase 4 yang telah ada. Apabila kebijakan cleaning berubah, skenario dan expected result perlu diperbarui.
- Phase 5 **bukan** implementasi data streaming ataupun pemisahan dataset untuk Hadoop; keduanya tahap berikutnya.
