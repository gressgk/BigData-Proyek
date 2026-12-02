
import csv
import json
import time
import argparse

from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone
from collections import Counter
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]

INPUT = ROOT / "data/processed/replay_sales.csv"
INBOX = ROOT / "stream_inbox"

BATCH_SIZE = 10
INTERVAL = 2
LIMIT = 500


def to_cents(value):
    return int(
        (Decimal(value) * 100).quantize(Decimal("1"))
    )


def read_dataset(input_path, limit):
    if not input_path.is_file():
        raise FileNotFoundError(
            f"Dataset not found: {input_path}"
        )

    with input_path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:
        rows = list(csv.DictReader(file))

    # Sort transactions chronologically
    rows.sort(
        key=lambda row: (
            row["purchase_timestamp"],
            row["order_id"],
            int(row["order_item_id"])
        )
    )

    # Limit 0 means full dataset
    if limit == 0:
        return rows

    # Select complete orders
    order_counts = Counter(
        row["order_id"] for row in rows
    )

    selected_orders = set()
    selected_count = 0

    for row in rows:
        order_id = row["order_id"]

        if order_id in selected_orders:
            continue

        selected_orders.add(order_id)
        selected_count += order_counts[order_id]

        if selected_count >= limit:
            break

    return [
        row for row in rows
        if row["order_id"] in selected_orders
    ]


def create_event(row, event_time):
    return {
        "event_id": (
            f"{row['order_id']}:"
            f"{row['order_item_id']}"
        ),
        "order_id": row["order_id"],
        "order_item_id": int(row["order_item_id"]),
        "product_id": row["product_id"],
        "seller_id": row["seller_id"],
        "category": row["category"],
        "business_segment": row["business_segment"],
        "customer_state": row["customer_state"],

        # Original transaction time
        "purchase_timestamp": row["purchase_timestamp"],
        "sales_month": row["sales_month"],
        "sales_hour": int(row["sales_hour"]),

        # Convert monetary values to integer cents
        "price_cents": to_cents(row["price"]),
        "freight_cents": to_cents(row["freight_value"]),
        "gross_cents": to_cents(row["gross_amount"]),

        "order_status": row["order_status"],
        "source_seller_matched": (
            row["source_seller_matched"].lower() == "true"
        ),

        # Simulated arrival time
        "event_time": event_time
    }


def write_batch(events, inbox, batch_number):
    staging = inbox / ".staging"

    staging.mkdir(parents=True, exist_ok=True)

    filename = (
        f"batch_{batch_number:05d}_"
        f"{uuid4().hex}.json"
    )

    staging_path = staging / filename
    output_path = inbox / filename

    # Write complete file into staging
    with staging_path.open(
        "w",
        encoding="utf-8"
    ) as file:
        for event in events:
            file.write(
                json.dumps(event, ensure_ascii=False)
                + "\n"
            )

    # Atomic rename into stream inbox
    staging_path.replace(output_path)

    return output_path


def run_producer(rows, inbox, batch_size, interval):
    total_items = 0
    total_revenue = 0
    total_batches = 0

    inbox.mkdir(parents=True, exist_ok=True)

    print("\n=== RETAILPULSE REPLAY PRODUCER ===")

    print("Total selected items:", len(rows))
    print("Batch size:", batch_size)
    print("Interval:", interval, "seconds")
    print("Inbox:", inbox)

    print("\n=== START STREAMING REPLAY ===")

    for start in range(0, len(rows), batch_size):
        batch_rows = rows[start:start + batch_size]

        event_time = (
            datetime.now(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )

        events = [
            create_event(row, event_time)
            for row in batch_rows
        ]

        total_batches += 1

        output_path = write_batch(
            events,
            inbox,
            total_batches
        )

        batch_revenue = sum(
            event["price_cents"]
            for event in events
        )

        total_items += len(events)
        total_revenue += batch_revenue

        print(
            f"[BATCH {total_batches:04d}] "
            f"Items: {len(events)} | "
            f"Revenue cents: {batch_revenue} | "
            f"Total items: {total_items}/{len(rows)}"
        )

        print("File:", output_path.name)

        if start + batch_size < len(rows):
            time.sleep(interval)

    print("\n=== REPLAY SUMMARY ===")

    print("Total batches:", total_batches)
    print("Total items:", total_items)
    print("Total revenue cents:", total_revenue)

    revenue_brl = Decimal(total_revenue) / 100

    print(f"Total revenue BRL: R$ {revenue_brl:,.2f}")

    print("\n[REPLAY PRODUCER COMPLETED]")


def main():
    parser = argparse.ArgumentParser(
        description="RetailPulse Replay Producer"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=LIMIT
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=BATCH_SIZE
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=INTERVAL
    )

    parser.add_argument(
        "--inbox",
        type=Path,
        default=INBOX
    )

    args = parser.parse_args()

    if args.limit < 0:
        parser.error("Limit cannot be negative")

    if args.batch_size <= 0:
        parser.error("Batch size must be positive")

    if args.interval < 0:
        parser.error("Interval cannot be negative")

    rows = read_dataset(INPUT, args.limit)

    if not rows:
        raise ValueError("Replay dataset is empty")

    run_producer(
        rows,
        args.inbox.resolve(),
        args.batch_size,
        args.interval
    )


if __name__ == "__main__":
    main()
