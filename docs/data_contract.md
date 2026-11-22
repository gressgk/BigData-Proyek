# RetailPulse — Data Contract (Phase 6)

## Ownership & consumers
- Producer: Member 1 (ETL/Data Quality).
- Consumer A: Member 2 (Hadoop/HDFS/Hive) — `data/processed/historical_sales.csv`.
- Consumer B: Member 3 (Spark Structured Streaming) — `data/processed/replay_sales.csv` used as the source for a file/event replay simulator.
- Dashboard consumer: Member 4 (outputs from Members 2 and 3, not raw CSV as the final analytics source).

## Business definition & grain
- **Grain:** one row per `(order_id, order_item_id)`.
- **Scope:** only orders with `order_status = delivered`.
- **Currency:** BRL (Brazilian real).
- **Sales revenue:** sum of `price` (shipping excluded); one item line is *not* necessarily one distinct order.
- **Gross amount (project definition):** `price + freight_value` (not profit).
- **Total orders:** distinct count of `order_id`, not number of item rows.
- Marketing enrichment is incomplete; `business_segment = Unknown` must not be represented as a measured segment.

## Schema (same for both outputs)
| Column | Logical type | Description |
|---|---|---|
| `order_id` | string | Unique order identifier, repeated across items |
| `order_item_id` | integer | Item number within the order |
| `product_id` | string | Product identifier |
| `seller_id` | string | Seller identifier |
| `category` | string | Standardized product category |
| `business_segment` | string | Seller segment or `Unknown` |
| `customer_state` | string | Customer's Brazilian state |
| `purchase_timestamp` | timestamp string | `YYYY-MM-DD HH:MM:SS`, interpreted as source-local naive time (no timezone asserted) |
| `sales_month` | string | `YYYY-MM` derived from purchase timestamp |
| `sales_hour` | integer | Hour 0–23 |
| `price` | decimal, 2 places | Product item sales value in BRL |
| `freight_value` | decimal, 2 places | Shipping value in BRL |
| `gross_amount` | decimal, 2 places | Price + freight value |
| `order_status` | string | `delivered` in final output |
| `source_seller_matched` | boolean-compatible string | `true` / `false` after CSV export |

## Partition rule
- Each distinct order is assigned based on its **earliest purchase timestamp**; ties use `order_id` for reproducibility.
- Earliest ~80% of **orders** go to historical, remaining ~20% go to replay. Because orders have multiple items, row percentage need not be exactly 80/20.
- No `order_id` or `(order_id, order_item_id)` overlap across the two outputs; total row count and `price` revenue must reconcile exactly.
- A replay event should use `(order_id, order_item_id)` as its stable ID for deduplication. The producer must not silently regenerate IDs when replaying.
- The replay stream is **simulated from historical Kaggle events**. If the producer creates new arrival times for demonstration, keep them separate from `purchase_timestamp`.

## Processing agreements
**Member 2:** Load historical CSV (including header handling), verify types, then aggregate revenue by category/month/state, and distinct orders. Validate totals against `partition_report.json` for the historical subset. Hadoop batch and Hive query outputs should be labeled **historical subset**.

**Member 3:** Read replay CSV in chronological order, emit new files/messages gradually (don't append to an already-ingested file in Spark file stream). Spark processing should deduplicate using the stable order-item key and report replay-subset metrics. For window aggregations specify whether window time is original purchase time or simulated arrival time.

**Member 4:** Label historical and replay metrics separately unless intentionally combining disjoint subsets. Combined total = historical + replay, never add a full-dataset total to either subset.

## Validation and handover
1. `python src/etl/extract.py`
2. `python src/etl/transform.py`
3. `python src/etl/clean.py`
4. `python src/etl/transform_features.py`
5. `python src/etl/partition.py`
6. Verify `outputs/quality/partition_report.json` has `status: PASS` and all checks are true.

The large CSVs are generated artifacts; do **not** commit them if excluded by `.gitignore`. Team members can reproduce locally, or the producer can distribute via the team's private Drive with permission checks. Do not claim production real-time ingestion: it is a replay demonstration.
