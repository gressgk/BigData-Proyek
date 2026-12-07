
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
    validate_events,
    start_pipeline,
    process_available,
    stop_queries
)

from aggregation import (
    aggregate_categories,
    aggregate_windows,
    save_category_snapshot,
    save_window_snapshot
)

sys.path.insert(
    0,
    str(ROOT / "src/rdd")
)

from rdd_validation import (
    parse_row,
    load_hadoop_metrics,
    compare_with_hadoop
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


def replay_event(order_id, category, price, event_time):
    row = {
        **sample_row(),
        "order_id": order_id,
        "category": category,
        "price": price
    }

    return create_event(row, event_time)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_rejected(output):
    records = []

    for path in (output / "rejected_events").glob("part-*.json"):
        with path.open(encoding="utf-8") as file:
            records.extend(json.loads(line) for line in file)

    return records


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


class TestRddValidation(unittest.TestCase):

    def hadoop_file(self, directory):
        path = Path(directory) / "historical_metrics.json"

        path.write_text(
            """{
                "source": "Hadoop MapReduce",
                "data_scope": "historical",
                "currency": "BRL",
                "summary": {
                    "total_revenue": 150.10,
                    "items_sold": 3,
                    "total_orders": 2,
                    "average_order_value": 75.05
                },
                "category_revenue": {
                    "electronics": 100.10,
                    "furniture": 50.00
                }
            }""",
            encoding="utf-8"
        )

        return path

    def totals(self):
        return {
            "total_items": 3,
            "total_orders": 2,
            "total_revenue_cents": 15010
        }

    # TEST 11
    def test_parse_row_uses_integer_cents(self):
        columns = ["order_id", "category", "price"]

        self.assertEqual(
            parse_row('ORD-1,"home, garden",0.29', columns),
            ("ORD-1", "home, garden", 29)
        )

    # TEST 12
    def test_hadoop_comparison_pass(self):
        with TemporaryDirectory() as directory:
            hadoop = load_hadoop_metrics(
                self.hadoop_file(directory)
            )

        self.assertEqual(
            hadoop["category_cents"],
            {"electronics": 10010, "furniture": 5000}
        )

        result = compare_with_hadoop(
            {"electronics": 10010, "furniture": 5000},
            self.totals(),
            hadoop
        )

        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["categories_matched"], 2)

    # TEST 13
    def test_hadoop_comparison_detects_one_cent_difference(self):
        with TemporaryDirectory() as directory:
            hadoop = load_hadoop_metrics(
                self.hadoop_file(directory)
            )

        result = compare_with_hadoop(
            {"electronics": 10011, "toys": 5000},
            self.totals(),
            hadoop
        )

        self.assertEqual(result["status"], "FAIL")
        self.assertFalse(result["checks"]["category_revenue"])
        self.assertFalse(result["checks"]["category_set"])
        self.assertEqual(result["missing_in_rdd"], ["furniture"])
        self.assertEqual(result["missing_in_hadoop"], ["toys"])
        self.assertEqual(
            result["mismatches"],
            [{
                "category": "electronics",
                "rdd_cents": 10011,
                "hadoop_cents": 10010
            }]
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

    def run_pipeline(self, inbox, checkpoint, output):
        return start_pipeline(
            self.spark,
            inbox,
            checkpoint,
            output,
            ingest_interval="1 second",
            aggregate_interval="1 second"
        )

    # TEST 9
    def test_new_files_duplicates_and_invalid_events(self):
        with TemporaryDirectory() as directory:
            base = Path(directory)
            inbox = base / "inbox"
            output = base / "output"

            queries = self.run_pipeline(
                inbox,
                base / "checkpoint",
                output
            )

            try:
                # File 1 arrives while the queries are running
                write_batch([
                    replay_event("ORD-A", "electronics", "100.00",
                                 "2026-11-30T14:00:05Z"),
                    replay_event("ORD-B", "furniture", "50.00",
                                 "2026-11-30T14:00:06Z")
                ], inbox, 1)

                process_available(queries)

                live = read_json(output / "live_metrics.json")
                self.assertEqual(live["revenue_cents"], 15000)
                self.assertEqual(live["items_received"], 2)

                # File 2 re-sends ORD-A (duplicate) and adds ORD-C
                write_batch([
                    replay_event("ORD-A", "electronics", "100.00",
                                 "2026-11-30T14:00:40Z"),
                    replay_event("ORD-C", "electronics", "25.00",
                                 "2026-11-30T14:00:41Z")
                ], inbox, 2)

                process_available(queries)

                live = read_json(output / "live_metrics.json")
                self.assertEqual(live["revenue_cents"], 17500)
                self.assertEqual(live["items_received"], 3)

                categories = {
                    row["category"]: (
                        row["revenue_cents"],
                        row["items_received"]
                    )
                    for row in read_json(
                        output / "trending_categories.json"
                    )
                }

                self.assertEqual(categories, {
                    "electronics": (12500, 2),
                    "furniture": (5000, 1)
                })

                windows = {
                    row["window_start"]: row["items_received"]
                    for row in read_json(
                        output / "window_metrics.json"
                    )
                }

                self.assertEqual(windows, {
                    "2026-11-30T14:00:00Z": 2,
                    "2026-11-30T14:00:30Z": 1
                })

                # File 3 contains an invalid event only
                write_batch([
                    replay_event("ORD-D", "toys", "-5.00",
                                 "2026-11-30T14:00:50Z")
                ], inbox, 3)

                process_available(queries)

                live = read_json(output / "live_metrics.json")
                self.assertEqual(live["revenue_cents"], 17500)
                self.assertEqual(live["items_received"], 3)

                rejected = read_rejected(output)
                self.assertEqual(len(rejected), 1)
                self.assertEqual(rejected[0]["event_id"], "ORD-D:1")
                self.assertEqual(
                    rejected[0]["validation_status"],
                    "INVALID_PRICE"
                )

            finally:
                stop_queries(queries)

    # TEST 10
    def test_checkpoint_recovery_after_restart(self):
        with TemporaryDirectory() as directory:
            base = Path(directory)
            inbox = base / "inbox"
            checkpoint = base / "checkpoint"
            output = base / "output"

            # Run 1
            queries = self.run_pipeline(inbox, checkpoint, output)

            try:
                write_batch([
                    replay_event("ORD-A", "electronics", "100.00",
                                 "2026-11-30T14:00:05Z"),
                    replay_event("ORD-B", "furniture", "50.00",
                                 "2026-11-30T14:00:06Z")
                ], inbox, 1)

                process_available(queries)
            finally:
                stop_queries(queries)

            # Run 2: same inbox and checkpoint, nothing deleted
            queries = self.run_pipeline(inbox, checkpoint, output)

            try:
                process_available(queries)

                # Old files must not be counted again
                live = read_json(output / "live_metrics.json")
                self.assertEqual(live["revenue_cents"], 15000)
                self.assertEqual(live["items_received"], 2)

                # Duplicate of ORD-B from before the restart + new ORD-E
                write_batch([
                    replay_event("ORD-B", "furniture", "50.00",
                                 "2026-11-30T14:01:00Z"),
                    replay_event("ORD-E", "toys", "10.00",
                                 "2026-11-30T14:01:01Z")
                ], inbox, 2)

                process_available(queries)

                live = read_json(output / "live_metrics.json")
                self.assertEqual(live["revenue_cents"], 16000)
                self.assertEqual(live["items_received"], 3)

            finally:
                stop_queries(queries)


if __name__ == "__main__":
    unittest.main(verbosity=2)
