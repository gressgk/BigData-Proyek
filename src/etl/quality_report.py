from datetime import datetime, timezone
from pathlib import Path
import json

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "processed"
QUALITY_DIR = ROOT / "outputs" / "quality"
OUTPUT = DATA_DIR / "data_quality_report.json"

DUPLICATE_REASON = "duplicate_order_item_key"


def read_json(path):
    if not path.is_file():
        raise FileNotFoundError(f"Missing {path}. Run the ETL steps first.")
    return json.loads(path.read_text(encoding="utf-8"))


def count_duplicates(path):
    if not path.is_file():
        return 0
    rejected = pd.read_csv(path, usecols=["rejection_reason"], low_memory=False)
    reasons = rejected["rejection_reason"].fillna("").astype(str)
    return int(reasons.str.contains(DUPLICATE_REASON, regex=False).sum())


def percent(part, whole):
    return round(100 * part / whole, 2) if whole else 0.0


def join_coverage(path):
    header = pd.read_csv(path, nrows=0)
    wanted = ["mql_id", "product_category_name", "product_category_name_english"]
    present = [c for c in wanted if c in header.columns]
    df = pd.read_csv(path, usecols=present, low_memory=False)
    total = len(df)
    coverage = {}
    if "mql_id" in df.columns:
        matched = int(df["mql_id"].notna().sum())
        coverage["matched_sellers_percent"] = percent(matched, total)
        coverage["unmatched_sellers_percent"] = percent(total - matched, total)
    if {"product_category_name", "product_category_name_english"} <= set(df.columns):
        has_name = df["product_category_name"].notna()
        translated = int((has_name & df["product_category_name_english"].notna()).sum())
        coverage["category_translation_percent"] = percent(translated, int(has_name.sum()))
    return coverage, total, len(header.columns)


def build_report():
    cleaning = read_json(QUALITY_DIR / "cleaning_report.json")
    integrated = DATA_DIR / "integrated_sales.csv"
    if not integrated.is_file():
        raise FileNotFoundError(f"Missing {integrated}. Run transform.py first.")

    duplicates = count_duplicates(DATA_DIR / "rejected_records.csv")
    rejected_total = int(cleaning["rejected_invalid_or_duplicate"])
    rejected = rejected_total - duplicates
    valid = int(cleaning["clean_rows"])
    excluded = int(cleaning["excluded_non_delivered"])
    input_rows = int(cleaning["input_rows"])

    if input_rows != valid + rejected + duplicates + excluded:
        raise ValueError("Row counts do not reconcile")

    coverage, integrated_rows, columns_before = join_coverage(integrated)

    columns_after = None
    clean_path = DATA_DIR / "clean_sales.csv"
    if clean_path.is_file():
        columns_after = len(pd.read_csv(clean_path, nrows=0).columns)

    report = {
        "input_rows": input_rows,
        "valid_rows": valid,
        "rejected_rows": rejected,
        "duplicate_removed": duplicates,
        "excluded_rows": excluded,
        "join_coverage": coverage,
        "missing_freight_filled": int(cleaning.get("missing_freight_filled", 0)),
        "columns_before_reduction": columns_before,
        "columns_after_reduction": columns_after,
        "integrated_rows": integrated_rows,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "note": "valid + rejected + duplicate_removed + excluded = input",
    }

    partition_path = QUALITY_DIR / "partition_report.json"
    if partition_path.is_file():
        partition = read_json(partition_path)
        report["historical_rows"] = partition.get("historical_rows")
        report["replay_rows"] = partition.get("replay_rows")

    return report


def main():
    report = build_report()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print("[QUALITY REPORT COMPLETE]")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"Saved: {OUTPUT}")


if __name__ == "__main__":
    main()
