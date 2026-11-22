# RetailPulse — Data Dictionary (Draft)

Generated from original CSV headers. Business definitions must be reviewed by the team.

## orders — 99,441 rows

| Column | Pandas dtype | Missing | Meaning (fill manually) |
|---|---|---:|---|
| `order_id` | `str` | 0 | TBD |
| `customer_id` | `str` | 0 | TBD |
| `order_status` | `str` | 0 | TBD |
| `order_purchase_timestamp` | `str` | 0 | TBD |
| `order_approved_at` | `str` | 160 | TBD |
| `order_delivered_carrier_date` | `str` | 1,783 | TBD |
| `order_delivered_customer_date` | `str` | 2,965 | TBD |
| `order_estimated_delivery_date` | `str` | 0 | TBD |

## order_items — 112,650 rows

| Column | Pandas dtype | Missing | Meaning (fill manually) |
|---|---|---:|---|
| `order_id` | `str` | 0 | TBD |
| `order_item_id` | `int64` | 0 | TBD |
| `product_id` | `str` | 0 | TBD |
| `seller_id` | `str` | 0 | TBD |
| `shipping_limit_date` | `str` | 0 | TBD |
| `price` | `float64` | 0 | TBD |
| `freight_value` | `float64` | 0 | TBD |

## products — 32,951 rows

| Column | Pandas dtype | Missing | Meaning (fill manually) |
|---|---|---:|---|
| `product_id` | `str` | 0 | TBD |
| `product_category_name` | `str` | 610 | TBD |
| `product_name_lenght` | `float64` | 610 | TBD |
| `product_description_lenght` | `float64` | 610 | TBD |
| `product_photos_qty` | `float64` | 610 | TBD |
| `product_weight_g` | `float64` | 2 | TBD |
| `product_length_cm` | `float64` | 2 | TBD |
| `product_height_cm` | `float64` | 2 | TBD |
| `product_width_cm` | `float64` | 2 | TBD |

## customers — 99,441 rows

| Column | Pandas dtype | Missing | Meaning (fill manually) |
|---|---|---:|---|
| `customer_id` | `str` | 0 | TBD |
| `customer_unique_id` | `str` | 0 | TBD |
| `customer_zip_code_prefix` | `int64` | 0 | TBD |
| `customer_city` | `str` | 0 | TBD |
| `customer_state` | `str` | 0 | TBD |

## categories — 71 rows

| Column | Pandas dtype | Missing | Meaning (fill manually) |
|---|---|---:|---|
| `product_category_name` | `str` | 0 | TBD |
| `product_category_name_english` | `str` | 0 | TBD |

## closed_deals — 842 rows

| Column | Pandas dtype | Missing | Meaning (fill manually) |
|---|---|---:|---|
| `mql_id` | `str` | 0 | TBD |
| `seller_id` | `str` | 0 | TBD |
| `sdr_id` | `str` | 0 | TBD |
| `sr_id` | `str` | 0 | TBD |
| `won_date` | `str` | 0 | TBD |
| `business_segment` | `str` | 1 | TBD |
| `lead_type` | `str` | 6 | TBD |
| `lead_behaviour_profile` | `str` | 177 | TBD |
| `has_company` | `object` | 779 | TBD |
| `has_gtin` | `object` | 778 | TBD |
| `average_stock` | `str` | 776 | TBD |
| `business_type` | `str` | 10 | TBD |
| `declared_product_catalog_size` | `float64` | 773 | TBD |
| `declared_monthly_revenue` | `float64` | 0 | TBD |
