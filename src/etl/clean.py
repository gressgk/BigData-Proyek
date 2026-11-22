
from pathlib import Path
import json
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "processed"
REPORT_DIR = ROOT / "outputs" / "quality"


def clean_data():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    input_path = DATA_DIR / "integrated_sales.csv"
    if not input_path.exists():
        raise FileNotFoundError(
            "Run transform.py (Phase 3) first."
        )

    df = pd.read_csv(input_path, low_memory=False)
    input_rows = len(df)

    # 1. Standardize columns needed for validation.
    df["price"] = pd.to_numeric(
        df["price"], errors="coerce"
    )
    df["freight_value"] = pd.to_numeric(
        df["freight_value"], errors="coerce"
    )
    df["order_item_id"] = pd.to_numeric(
        df["order_item_id"], errors="coerce"
    )
    df["purchase_timestamp"] = pd.to_datetime(
        df["order_purchase_timestamp"],
        errors="coerce"
    )

    # 2. Filter completed orders.
    # Other statuses are excluded, NOT invalid.
    delivered = df["order_status"].eq("delivered")

    excluded = df.loc[~delivered].copy()
    df = df.loc[delivered].copy()

    # 3. Identify invalid records.
    invalid_key = df[
        ["order_id", "product_id", "seller_id"]
    ].isna().any(axis=1)

    invalid_item = (
        df["order_item_id"].isna()
        | (df["order_item_id"] < 1)
        | (df["order_item_id"] % 1 != 0)
    )

    invalid_price = (
        df["price"].isna()
        | (df["price"] < 0)
    )

    invalid_date = df["purchase_timestamp"].isna()

    invalid = (
        invalid_key
        | invalid_item
        | invalid_price
        | invalid_date
    )

    rejected = df.loc[invalid].copy()
    rejected["rejection_reason"] = ""

    for condition, reason in [
        (invalid_key, "missing_required_key"),
        (invalid_item, "invalid_order_item_id"),
        (invalid_price, "invalid_price"),
        (invalid_date, "invalid_purchase_date"),
    ]:
        rejected.loc[
            condition.loc[rejected.index],
            "rejection_reason"
        ] += reason + ";"

    df = df.loc[~invalid].copy()

    # 4. Check duplicate item keys.
    duplicate = df.duplicated(
        subset=["order_id", "order_item_id"],
        keep="first"
    )

    duplicates = df.loc[duplicate].copy()
    duplicates["rejection_reason"] = (
        "duplicate_order_item_key"
    )

    rejected = pd.concat(
        [rejected, duplicates],
        ignore_index=True
    )
    df = df.loc[~duplicate].copy()

    # 5. Handle optional missing values.
    missing_freight = int(
        df["freight_value"].isna().sum()
    )
    df["freight_value"] = (
        df["freight_value"].fillna(0)
    )

    df["customer_state"] = (
        df["customer_state"].fillna("Unknown")
    )

    # 6. Record validation summary.
    report = {
        "input_rows": input_rows,
        "excluded_non_delivered": len(excluded),
        "rejected_invalid_or_duplicate": len(rejected),
        "clean_rows": len(df),
        "missing_freight_filled": missing_freight,
        "status": "completed"
    }

    assert (
        input_rows
        == len(excluded) + len(rejected) + len(df)
    ), "Row reconciliation failed"

    # 7. Save intermediate outputs.
    df.to_csv(
        DATA_DIR / "clean_stage.csv",
        index=False
    )

    rejected.to_csv(
        DATA_DIR / "rejected_records.csv",
        index=False
    )

    excluded.to_csv(
        DATA_DIR / "excluded_orders.csv",
        index=False
    )

    with open(
        REPORT_DIR / "cleaning_report.json",
        "w",
        encoding="utf-8"
    ) as f:
        json.dump(report, f, indent=2)

    print("\n[CLEANING COMPLETE]")
    print(json.dumps(report, indent=2))

    return df


if __name__ == "__main__":
    clean_data()
