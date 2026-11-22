# RetailPulse — Initial EDA Report

Generated from the six source CSVs; no cleaning or joins have been performed.

## Dataset overview

| Dataset | Rows | Columns | Full-row duplicates | Candidate-key duplicates |
|---|---:|---:|---:|---:|
| orders | 99,441 | 8 | 0 | 0 |
| order_items | 112,650 | 7 | 0 | 0 |
| products | 32,951 | 9 | 0 | 0 |
| customers | 99,441 | 5 | 0 | 0 |
| categories | 71 | 2 | 0 | 0 |
| closed_deals | 842 | 14 | 0 | 0 |

## Join-key coverage

| Left -> Right | Key | Match rate (left non-null rows) | Right key unique? |
|---|---|---:|---|
| order_items -> orders | `order_id` | 100.00% | Yes |
| order_items -> products | `product_id` | 100.00% | Yes |
| orders -> customers | `customer_id` | 100.00% | Yes |
| products -> categories | `product_category_name` | 99.96% | Yes |
| order_items -> closed_deals | `seller_id` | 4.48% | Yes |

## Observations and decisions to review

- Repeated `order_id` in order_items is normal; inspect composite key (`order_id`, `order_item_id`).
- Check whether `closed_deals.seller_id` is unique before joining; otherwise select/aggregate seller information first.
- Compare which `order_status` values to include in historical revenue; the plan uses delivered orders.
- A missing seller in marketing funnel does not automatically invalidate the order.
- `order_purchase_timestamp` represents historical time, not the time replayed transactions arrive.
- Record cleaning rules and expected effects before implementing transformations.

## Output files

- `outputs/eda/dataset_summary.csv`
- `outputs/eda/column_profile.csv`
- `outputs/eda/relationship_checks.csv`
- `outputs/eda/order_status_counts.json`
- `docs/data_dictionary.md`
