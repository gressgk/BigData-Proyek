
import json

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F


def write_json_atomic(path, data):
    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_path = path.parent / (
        f".{path.name}.{uuid4().hex}.tmp"
    )

    with temp_path.open(
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(
            data,
            file,
            indent=4,
            ensure_ascii=False
        )

    temp_path.replace(path)


def aggregate_categories(stream_df):
    return (
        stream_df
        .groupBy("category")
        .agg(
            F.sum("price_cents").alias(
                "revenue_cents"
            ),
            F.count("*").alias(
                "items_received"
            )
        )
    )


def aggregate_windows(stream_df):
    return (
        stream_df
        .groupBy(
            F.window("event_time", "30 seconds")
        )
        .agg(
            F.count("*").alias(
                "items_received"
            )
        )
        .select(
            F.date_format(
                F.col("window.start"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("window_start"),

            F.date_format(
                F.col("window.end"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("window_end"),

            F.col("items_received")
        )
    )


def save_category_snapshot(
    batch_df,
    batch_id,
    output_dir
):
    categories = [
        row.asDict()
        for row in batch_df.collect()
    ]

    categories.sort(
        key=lambda row: (
            -row["revenue_cents"],
            row["category"]
        )
    )

    total_revenue = sum(
        row["revenue_cents"]
        for row in categories
    )

    total_items = sum(
        row["items_received"]
        for row in categories
    )

    updated_at = (
        datetime.now(timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )

    live_metrics = {
        "revenue_cents": total_revenue,
        "items_received": total_items,
        "updated_at": updated_at
    }

    write_json_atomic(
        output_dir / "trending_categories.json",
        categories
    )

    write_json_atomic(
        output_dir / "live_metrics.json",
        live_metrics
    )

    print(
        f"[LIVE METRICS | Batch {batch_id}] "
        f"Items: {total_items} | "
        f"Revenue cents: {total_revenue}",
        flush=True
    )


def save_window_snapshot(
    batch_df,
    batch_id,
    output_dir
):
    windows = [
        row.asDict()
        for row in batch_df.collect()
    ]

    windows.sort(
        key=lambda row: row["window_start"]
    )

    write_json_atomic(
        output_dir / "window_metrics.json",
        windows
    )

    print(
        f"[WINDOW METRICS | Batch {batch_id}] "
        f"Total windows: {len(windows)}",
        flush=True
    )
