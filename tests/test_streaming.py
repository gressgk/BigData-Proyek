
import csv
import sys
import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/streaming")
)

from producer import (
    to_cents,
    read_dataset,
    create_event,
    write_batch
)

from schema import EVENT_SCHEMA

from stream_processor import (
    create_spark,
    validate_events
)

from aggregation import (
    aggregate_categories,
    aggregate_windows,
    save_category_snapshot,
    save_window_snapshot
)


# Test fixture
def sample_row():
    return {
        "order_id": "ORD-001",
        "order_item_id": "1",
        "product_id": "PRD-001",
        "seller_id": "SLR-001",
        "category": "electronics",
        "business_segment": "Unknown",
        "customer_state": "SP",
        "purchase_timestamp": "2018-05-26 18:51:09",
        "sales_month": "2018-05",
        "sales_hour": "18",
        "price": "74.99",
        "freight_value": "13.88",
        "gross_amount": "88.87",
        "order_status": "delivered",
        "source_seller_matched": "false"
    }


def sample_event():
    event = create_event(
        sample_row(),
        "2026-11-30T14:00:05Z"
    )

    event["event_time"] = datetime.fromisoformat(
        event["event_time"].replace("Z", "+00:00")
    )

    return event


class TestProducer(unittest.TestCase):

    # TEST 1
    def test_monetary_conversion(self):
        self.assertEqual(to_cents("74.99"), 7499)
        self.assertEqual(to_cents("37.9"), 3790)
        self.assertEqual(to_cents("0.01"), 1)
        self.assertEqual(to_cents("0"), 0)

    # TEST 2
    def test_complete_order_selection(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "replay.csv"

            row1 = sample_row()

            row2 = {
                **sample_row(),
                "order_item_id": "2"
            }

            row3 = {
                **sample_row(),
                "order_id": "ORD-002",
                "purchase_timestamp":
                    "2018-05-26 19:00:00"
            }

            with path.open(
                "w",
                encoding="utf-8",
                newline=""
            ) as file:

                writer = csv.DictWriter(
                    file,
                    fieldnames=list(row1.keys())
                )

                writer.writeheader()
                writer.writerows([row1, row2, row3])

            rows = read_dataset(path, limit=1)

            self.assertEqual(len(rows), 2)

            self.assertTrue(
                all(
                    row["order_id"] == "ORD-001"
                    for row in rows
                )
            )

    # TEST 3
    def test_event_generation(self):
        row = sample_row()

        event1 = create_event(
            row,
            "2026-11-30T14:00:05Z"
        )

        event2 = create_event(
            row,
            "2026-11-30T14:01:05Z"
        )

        self.assertEqual(
            event1["event_id"],
            "ORD-001:1"
        )

        self.assertEqual(
            event1["event_id"],
            event2["event_id"]
        )

        self.assertEqual(event1["price_cents"], 7499)
        self.assertEqual(event1["freight_cents"], 1388)
        self.assertEqual(event1["gross_cents"], 8887)

        self.assertIsInstance(
            event1["order_item_id"],
            int
        )

        self.assertIsInstance(
            event1["price_cents"],
            int
        )

        self.assertFalse(
            event1["source_seller_matched"]
        )

        self.assertEqual(
            event1["purchase_timestamp"],
            row["purchase_timestamp"]
        )

        self.assertNotEqual(
            event1["event_time"],
            event2["event_time"]
        )

    # TEST 4
    def test_atomic_json_writing(self):
        with TemporaryDirectory() as directory:
            inbox = Path(directory)

            event = create_event(
                sample_row(),
                "2026-11-30T14:00:05Z"
            )

            path = write_batch(
                [event],
                inbox,
                1
            )

            self.assertTrue(path.is_file())

            with path.open(
                encoding="utf-8"
            ) as file:

                records = [
                    json.loads(line)
                    for line in file
                ]

            self.assertEqual(records, [event])

            self.assertEqual(
                len(list(
                    (inbox / ".staging").iterdir()
                )),
                0
            )


class TestSparkStreaming(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark()

        cls.spark.sparkContext.setLogLevel(
            "ERROR"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def create_test_dataframe(self):
        event1 = sample_event()

        event2 = {
            **sample_event(),
            "event_id": "ORD-002:1",
            "order_id": "ORD-002",
            "price_cents": 2501
        }

        event3 = {
            **sample_event(),
            "event_id": "ORD-003:1",
            "order_id": "ORD-003",
            "category": "furniture",
            "price_cents": 5000,
            "event_time": datetime.fromisoformat(
                "2026-11-30T14:00:35+00:00"
            )
        }

        return self.spark.createDataFrame(
            [event1, event2, event3],
            schema=EVENT_SCHEMA
        )

    # TEST 5
    def test_event_validation(self):
        events = [
            sample_event(),

            {
                **sample_event(),
                "price_cents": -10000
            },

            {
                **sample_event(),
                "event_id": None
            },

            {
                **sample_event(),
                "event_id": "WRONG-ID"
            },

            {
                **sample_event(),
                "event_time": None
            },

            {
                **sample_event(),
                "category": ""
            },

            {
                **sample_event(),
                "order_status": "cancelled"
            }
        ]

        df = self.spark.createDataFrame(
            events,
            schema=EVENT_SCHEMA
        )

        validated = validate_events(df)

        statuses = [
            row["validation_status"]
            for row in validated.select(
                "validation_status"
            ).collect()
        ]

        self.assertCountEqual(
            statuses,
            [
                "VALID",
                "INVALID_PRICE",
                "MISSING_ID",
                "INVALID_EVENT_ID",
                "INVALID_EVENT_TIME",
                "MISSING_CATEGORY",
                "INVALID_ORDER_STATUS"
            ]
        )

    # TEST 6
    def test_category_aggregation(self):
        df = self.create_test_dataframe()

        result = aggregate_categories(df)

        categories = {
            row["category"]: (
                row["revenue_cents"],
                row["items_received"]
            )
            for row in result.collect()
        }

        self.assertEqual(
            categories,
            {
                "electronics": (10000, 2),
                "furniture": (5000, 1)
            }
        )

    # TEST 7
    def test_window_aggregation(self):
        df = self.create_test_dataframe()

        result = aggregate_windows(df)

        windows = {
            row["window_start"]:
                row["items_received"]
            for row in result.collect()
        }

        self.assertEqual(
            windows,
            {
                "2026-11-30T14:00:00Z": 2,
                "2026-11-30T14:00:30Z": 1
            }
        )

    # TEST 8
    def test_json_snapshot(self):
        with TemporaryDirectory() as directory:
            output = Path(directory)

            df = self.create_test_dataframe()

            categories = aggregate_categories(df)
            windows = aggregate_windows(df)

            save_category_snapshot(
                categories,
                0,
                output
            )

            save_window_snapshot(
                windows,
                0,
                output
            )

            # Simulate repeated snapshot
            save_category_snapshot(
                categories,
                0,
                output
            )

            live = json.loads(
                (output / "live_metrics.json")
                .read_text()
            )

            self.assertEqual(
                live["revenue_cents"],
                15000
            )

            self.assertEqual(
                live["items_received"],
                3
            )

            self.assertTrue(
                (output / "trending_categories.json")
                .is_file()
            )

            self.assertTrue(
                (output / "window_metrics.json")
                .is_file()
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
