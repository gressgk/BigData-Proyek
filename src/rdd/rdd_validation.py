
import csv
import json

from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]

INPUT = ROOT / "data/processed/historical_sales.csv"
REPORT = ROOT / "outputs/quality/partition_report.json"
OUTPUT = ROOT / "outputs/rdd"


def to_cents(value):
    return int(
        (Decimal(value) * 100).quantize(Decimal("1"))
    )


def parse_row(line, columns):
    values = next(csv.reader([line]))

    if len(values) != len(columns):
        raise ValueError("Invalid CSV row")

    row = dict(zip(columns, values))

    return (
        row["order_id"],
        row["category"],
        to_cents(row["price"])
    )


def reduce_sales(a, b):
    return (
        a[0] + b[0],
        a[1] + b[1]
    )


def main():
    if not INPUT.is_file():
        raise FileNotFoundError(f"Missing dataset: {INPUT}")

    if not REPORT.is_file():
        raise FileNotFoundError(f"Missing report: {REPORT}")

    with REPORT.open("r", encoding="utf-8") as file:
        report = json.load(file)

    if report["status"] != "PASS":
        raise ValueError("ETL partition report is not PASS")

    spark = (
        SparkSession.builder
        .appName("RetailPulse RDD Validation")
        .getOrCreate()
    )

    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    try:
        print("\n=== RETAILPULSE RDD VALIDATION ===")

        # 1. Load CSV into RDD
        raw_rdd = sc.textFile(INPUT.as_uri())

        print("Spark Version:", spark.version)
        print("Spark Master:", sc.master)
        print("Initial Partitions:", raw_rdd.getNumPartitions())

        # 2. Read header
        header = raw_rdd.first()
        columns = next(csv.reader([header]))

        # 3. Filter header and parse CSV
        sales_rdd = (
            raw_rdd
            .filter(lambda line: line.strip() and line != header)
            .map(lambda line: parse_row(line, columns))
        )

        # 4. Repartition and cache
        sales_rdd = sales_rdd.repartition(4).cache()

        print("New Partitions:", sales_rdd.getNumPartitions())

        total_items = sales_rdd.count()

        print("\n=== SAMPLE DATA ===")

        for row in sales_rdd.take(5):
            print(row)

        # 5. Calculate historical metrics
        total_orders = (
            sales_rdd
            .map(lambda row: row[0])
            .distinct()
            .count()
        )

        total_revenue = (
            sales_rdd
            .map(lambda row: row[2])
            .sum()
        )

        # 6. Aggregate sales by category
        category_rdd = (
            sales_rdd
            .map(lambda row: (row[1], (row[2], 1)))
            .reduceByKey(reduce_sales)
            .cache()
        )

        total_categories = category_rdd.count()

        # 7. Display historical summary
        print("\n=== HISTORICAL SUMMARY ===")

        print("Total Items:", total_items)
        print("Total Orders:", total_orders)
        print("Total Categories:", total_categories)
        print("Revenue Cents:", total_revenue)

        revenue_brl = Decimal(total_revenue) / 100

        print(f"Revenue BRL: R$ {revenue_brl:,.2f}")

        # 8. Display top 10 categories
        print("\n=== TOP 10 CATEGORIES ===")

        top_categories = category_rdd.takeOrdered(
            10,
            key=lambda row: (-row[1][0], row[0])
        )

        for category, (revenue, items) in top_categories:
            revenue_brl = Decimal(revenue) / 100

            print(
                f"{category:30} "
                f"R$ {revenue_brl:>12,.2f} "
                f"Items: {items}"
            )

        # 9. Validate against ETL report
        checks = {
            "total_items": (
                total_items == report["historical_rows"]
            ),
            "total_orders": (
                total_orders == report["historical_orders"]
            ),
            "total_revenue": (
                total_revenue ==
                to_cents(report["historical_revenue_brl"])
            )
        }

        print("\n=== VALIDATION RESULTS ===")

        for name, passed in checks.items():
            status = "PASS" if passed else "FAIL"
            print(f"{name}: {status}")

        if not all(checks.values()):
            raise ValueError("RDD validation failed")

        # 10. Save RDD aggregation results
        OUTPUT.mkdir(parents=True, exist_ok=True)

        run_id = datetime.now(timezone.utc).strftime(
            "%Y%m%d_%H%M%S_%f"
        )

        output_path = OUTPUT / f"category_sales_{run_id}"

        category_rdd.saveAsTextFile(output_path.as_uri())

        print("\n[RDD VALIDATION PASS]")
        print("Output:", output_path)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
