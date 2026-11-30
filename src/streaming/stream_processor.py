
import argparse

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schema import EVENT_SCHEMA

from aggregation import (
    aggregate_categories,
    aggregate_windows,
    save_category_snapshot,
    save_window_snapshot
)


ROOT = Path(__file__).resolve().parents[2]


def create_spark():
    spark = (
        SparkSession.builder
        .appName("RetailPulse Structured Streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_stream(spark, inbox):
    inbox.mkdir(parents=True, exist_ok=True)

    return (
        spark.readStream
        .schema(EVENT_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(inbox.as_uri())
    )


def is_blank(column):
    return (
        F.col(column).isNull() |
        (F.trim(F.col(column)) == "")
    )


def validate_events(stream_df):
    expected_event_id = F.concat(
        F.col("order_id"),
        F.lit(":"),
        F.col("order_item_id").cast("string")
    )

    purchase_time = F.try_to_timestamp(
        F.col("purchase_timestamp"),
        F.lit("yyyy-MM-dd HH:mm:ss")
    )

    return stream_df.withColumn(
        "validation_status",

        F.when(
            F.col("_corrupt_record").isNotNull(),
            "MALFORMED_JSON_OR_TYPE"
        )
        .when(
            is_blank("event_id") |
            is_blank("order_id") |
            is_blank("product_id") |
            is_blank("seller_id"),
            "MISSING_ID"
        )
        .when(
            F.col("order_item_id").isNull() |
            (F.col("order_item_id") <= 0),
            "INVALID_ITEM_ID"
        )
        .when(
            F.col("event_id") != expected_event_id,
            "INVALID_EVENT_ID"
        )
        .when(
            F.col("price_cents").isNull() |
            (F.col("price_cents") < 0),
            "INVALID_PRICE"
        )
        .when(
            is_blank("category"),
            "MISSING_CATEGORY"
        )
        .when(
            purchase_time.isNull(),
            "INVALID_PURCHASE_TIMESTAMP"
        )
        .when(
            F.col("event_time").isNull(),
            "INVALID_EVENT_TIME"
        )
        .when(
            F.col("order_status").isNull() |
            (F.col("order_status") != "delivered"),
            "INVALID_ORDER_STATUS"
        )
        .otherwise("VALID")
    )


def main():
    parser = argparse.ArgumentParser(
        description="RetailPulse Stream Processor"
    )

    parser.add_argument(
        "--inbox",
        type=Path,
        default=ROOT / "stream_inbox"
    )

    parser.add_argument(
        "--checkpoint",
        type=Path,
        default=ROOT / "checkpoints/streaming"
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "outputs/streaming"
    )

    args = parser.parse_args()

    inbox = args.inbox.resolve()
    checkpoint = args.checkpoint.resolve()
    output_dir = args.output.resolve()

    accepted_path = output_dir / "accepted_events"
    rejected_path = output_dir / "rejected_events"

    inbox.mkdir(parents=True, exist_ok=True)
    checkpoint.mkdir(parents=True, exist_ok=True)
    accepted_path.mkdir(parents=True, exist_ok=True)
    rejected_path.mkdir(parents=True, exist_ok=True)

    spark = create_spark()

    queries = []

    try:
        print("\n=== RETAILPULSE STREAM PROCESSOR ===")

        print("Spark Version:", spark.version)
        print("Spark Master:", spark.sparkContext.master)
        print("Inbox:", inbox)
        print("Checkpoint:", checkpoint)
        print("Output:", output_dir)

        # 1. Read incoming events
        stream_df = read_stream(spark, inbox)

        # 2. Validate incoming events
        validated_df = validate_events(stream_df)

        # 3. Separate valid and invalid events
        valid_df = validated_df.filter(
            F.col("validation_status") == "VALID"
        )

        invalid_df = validated_df.filter(
            F.col("validation_status") != "VALID"
        )

        # 4. Remove duplicate events
        unique_df = (
            valid_df
            .select(
                "event_id",
                "category",
                "price_cents",
                "event_time"
            )
            .dropDuplicates(["event_id"])
        )

        # QUERY 1: Save unique valid events
        dedup_query = (
            unique_df.writeStream
            .queryName("retailpulse_deduplication")
            .format("parquet")
            .outputMode("append")
            .option(
                "checkpointLocation",
                (checkpoint / "deduplication").as_uri()
            )
            .option("path", accepted_path.as_uri())
            .trigger(processingTime="2 seconds")
            .start()
        )

        queries.append(dedup_query)

        # QUERY 2: Save invalid events
        rejected_query = (
            invalid_df.writeStream
            .queryName("retailpulse_rejected_events")
            .format("json")
            .outputMode("append")
            .option(
                "checkpointLocation",
                (checkpoint / "rejected").as_uri()
            )
            .option("path", rejected_path.as_uri())
            .trigger(processingTime="2 seconds")
            .start()
        )

        queries.append(rejected_query)

        # 5. Read accepted events as a new stream
        accepted_df = (
            spark.readStream
            .schema(unique_df.schema)
            .parquet(accepted_path.as_uri())
        )

        # 6. Build streaming aggregations
        category_df = aggregate_categories(
            accepted_df
        )

        window_df = aggregate_windows(
            accepted_df
        )

        # QUERY 3: Category and live metrics
        category_query = (
            category_df.writeStream
            .queryName("retailpulse_category_sales")
            .outputMode("complete")
            .option(
                "checkpointLocation",
                (checkpoint / "categories").as_uri()
            )
            .foreachBatch(
                lambda df, batch_id:
                    save_category_snapshot(
                        df,
                        batch_id,
                        output_dir
                    )
            )
            .trigger(processingTime="5 seconds")
            .start()
        )

        queries.append(category_query)

        # QUERY 4: Window metrics
        window_query = (
            window_df.writeStream
            .queryName("retailpulse_window_metrics")
            .outputMode("complete")
            .option(
                "checkpointLocation",
                (checkpoint / "windows").as_uri()
            )
            .foreachBatch(
                lambda df, batch_id:
                    save_window_snapshot(
                        df,
                        batch_id,
                        output_dir
                    )
            )
            .trigger(processingTime="5 seconds")
            .start()
        )

        queries.append(window_query)

        print("\n=== ACTIVE STREAMING QUERIES ===")

        for query in queries:
            print(
                query.name,
                "| Active:",
                query.isActive
            )

        print("\n[STREAM PROCESSOR RUNNING]")
        print("Waiting for incoming JSON files...")
        print("Press Ctrl+C to stop.\n")

        spark.streams.awaitAnyTermination()

    except KeyboardInterrupt:
        print("\nStopping stream processor...")

    finally:
        for query in reversed(queries):
            if query.isActive:
                query.stop()

        spark.stop()

        print("[STREAM PROCESSOR STOPPED]")


if __name__ == "__main__":
    main()

