
import csv
import json
import argparse

from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]

INPUT = ROOT / "data/processed/historical_sales.csv"
REPORT = ROOT / "outputs/quality/partition_report.json"
HADOOP_METRICS = ROOT / "outputs/batch/historical_metrics.json"
OUTPUT = ROOT / "outputs/rdd"


def to_cents(value):
    return int(
        (Decimal(str(value)) * 100).quantize(Decimal("1"))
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


def load_hadoop_metrics(path):
    """Read Member 2's historical_metrics.json; BRL values become cents."""
    with path.open("r", encoding="utf-8") as file:
        data = json.load(file, parse_float=Decimal)

    if data.get("data_scope") != "historical":
        raise ValueError("Hadoop metrics are not historical")

    summary = data["summary"]

    return {
        "total_revenue_cents": to_cents(summary["total_revenue"]),
        "items_sold": int(summary["items_sold"]),
        "total_orders": int(summary["total_orders"]),
        "category_cents": {
            category: to_cents(value)
            for category, value in data["category_revenue"].items()
        }
    }


def compare_with_hadoop(rdd_categories, totals, hadoop):
    """Compare RDD results with Hadoop per category, to the cent."""
    rdd_keys = set(rdd_categories)
    hadoop_keys = set(hadoop["category_cents"])

    mismatches = [
        {
            "category": category,
            "rdd_cents": rdd_categories[category],
            "hadoop_cents": hadoop["category_cents"][category]
        }
        for category in sorted(rdd_keys & hadoop_keys)
        if rdd_categories[category] != hadoop["category_cents"][category]
    ]

    checks = {
        "total_revenue": (
            totals["total_revenue_cents"] ==
            hadoop["total_revenue_cents"]
        ),
        "items_sold": totals["total_items"] == hadoop["items_sold"],
        "total_orders": totals["total_orders"] == hadoop["total_orders"],
        "category_set": rdd_keys == hadoop_keys,
        "category_revenue": not mismatches
    }

    return {
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "categories_rdd": len(rdd_keys),
        "categories_hadoop": len(hadoop_keys),
        "categories_matched": len(rdd_keys & hadoop_keys) - len(mismatches),
        "missing_in_rdd": sorted(hadoop_keys - rdd_keys),
        "missing_in_hadoop": sorted(rdd_keys - hadoop_keys),
        "mismatches": mismatches
    }


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)

    temp_path = path.with_suffix(".tmp")

    with temp_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=4, ensure_ascii=False)

    temp_path.replace(path)


def parse_args():
    parser = argparse.ArgumentParser(
        description="RetailPulse RDD Validation"
    )

    parser.add_argument("--input", type=Path, default=INPUT)
    parser.add_argument("--report", type=Path, default=REPORT)

    parser.add_argument(
        "--hadoop-metrics",
        type=Path,
        default=HADOOP_METRICS,
        help="historical_metrics.json produced by the Hadoop batch job"
    )

    parser.add_argument(
        "--require-hadoop",
        action="store_true",
        help="fail when the Hadoop metrics file is missing"
    )

    parser.add_argument("--output", type=Path, default=OUTPUT)

    return parser.parse_args()


def main():
    args = parse_args()

    if not args.input.is_file():
        raise FileNotFoundError(f"Missing dataset: {args.input}")

    if not args.report.is_file():
        raise FileNotFoundError(f"Missing report: {args.report}")

    hadoop_available = args.hadoop_metrics.is_file()

    if args.require_hadoop and not hadoop_available:
        raise FileNotFoundError(
            f"Missing Hadoop metrics: {args.hadoop_metrics}"
        )

    with args.report.open("r", encoding="utf-8") as file:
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
        raw_rdd = sc.textFile(args.input.resolve().as_uri())

        initial_partitions = raw_rdd.getNumPartitions()

        print("Spark Version:", spark.version)
        print("Spark Master:", sc.master)
        print("Initial Partitions:", initial_partitions)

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

        new_partitions = sales_rdd.getNumPartitions()

        print("New Partitions:", new_partitions)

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
        etl_checks = {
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

        print("\n=== VALIDATION VS ETL REPORT ===")

        for name, passed in etl_checks.items():
            status = "PASS" if passed else "FAIL"
            print(f"{name}: {status}")

        # 10. Validate against Hadoop MapReduce per category
        totals = {
            "total_items": total_items,
            "total_orders": total_orders,
            "total_revenue_cents": total_revenue
        }

        rdd_categories = {
            category: revenue
            for category, (revenue, _items)
            in category_rdd.collect()
        }

        print("\n=== VALIDATION VS HADOOP MAPREDUCE ===")

        if hadoop_available:
            hadoop_result = compare_with_hadoop(
                rdd_categories,
                totals,
                load_hadoop_metrics(args.hadoop_metrics)
            )

            print("Hadoop metrics:", args.hadoop_metrics)

            for name, passed in hadoop_result["checks"].items():
                status = "PASS" if passed else "FAIL"
                print(f"{name}: {status}")

            print(
                f"Categories matched: "
                f"{hadoop_result['categories_matched']}/"
                f"{hadoop_result['categories_hadoop']}"
            )

            for row in hadoop_result["mismatches"][:10]:
                print("MISMATCH:", row)

        else:
            hadoop_result = {
                "status": "SKIPPED",
                "reason": f"File not found: {args.hadoop_metrics}"
            }

            print(
                "SKIPPED: Hadoop metrics not found. "
                "Run the batch pipeline or pass --hadoop-metrics."
            )

        # 11. Save RDD aggregation results
        run_id = datetime.now(timezone.utc).strftime(
            "%Y%m%d_%H%M%S_%f"
        )

        output_path = args.output.resolve() / f"category_sales_{run_id}"

        output_path.parent.mkdir(parents=True, exist_ok=True)

        category_rdd.saveAsTextFile(output_path.as_uri())

        passed = (
            all(etl_checks.values()) and
            hadoop_result["status"] != "FAIL"
        )

        write_json(
            args.output.resolve() / "rdd_validation_report.json",
            {
                "status": "PASS" if passed else "FAIL",
                "generated_at_utc": datetime.now(timezone.utc)
                    .isoformat(timespec="seconds"),
                "spark_version": spark.version,
                "input_file": str(args.input),
                "partitions": {
                    "initial": initial_partitions,
                    "after_repartition": new_partitions
                },
                "totals": {
                    **totals,
                    "total_categories": total_categories
                },
                "etl_report_checks": etl_checks,
                "hadoop_comparison": {
                    "metrics_file": str(args.hadoop_metrics),
                    **hadoop_result
                },
                "category_output": str(output_path)
            }
        )

        if not passed:
            raise ValueError("RDD validation failed")

        print("\n[RDD VALIDATION PASS]")
        print("Output:", output_path)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
