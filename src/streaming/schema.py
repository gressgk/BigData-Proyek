
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    BooleanType,
    TimestampType
)


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("order_item_id", IntegerType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("business_segment", StringType(), True),
    StructField("customer_state", StringType(), True),

    StructField("purchase_timestamp", StringType(), True),
    StructField("sales_month", StringType(), True),
    StructField("sales_hour", IntegerType(), True),

    StructField("price_cents", LongType(), True),
    StructField("freight_cents", LongType(), True),
    StructField("gross_cents", LongType(), True),

    StructField("order_status", StringType(), True),
    StructField("source_seller_matched", BooleanType(), True),

    StructField("event_time", TimestampType(), True),

    # Capture malformed JSON records
    StructField("_corrupt_record", StringType(), True)
])
