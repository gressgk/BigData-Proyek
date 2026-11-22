"""RetailPulse Phase 6: deterministic, order-level chronological partitioning.

Run from repository root: python src/etl/partition.py
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "processed"
REPORT_DIR = ROOT / "outputs" / "quality"
INPUT = DATA_DIR / "clean_sales.csv"
HISTORICAL = DATA_DIR / "historical_sales.csv"
REPLAY = DATA_DIR / "replay_sales.csv"
REPORT = REPORT_DIR / "partition_report.json"
HISTORICAL_RATIO = 0.80  # split by distinct orders, not by rows
REQUIRED = [
    "order_id", "order_item_id", "product_id", "seller_id", "category",
    "business_segment", "customer_state", "purchase_timestamp", "sales_month",
    "sales_hour", "price", "freight_value", "gross_amount", "order_status",
    "source_seller_matched",
]


def cents_total(series: pd.Series) -> int:
    """Exact integer cents from two-decimal BRL input."""
    return sum(int((Decimal(str(x)) * 100).quantize(Decimal("1"))) for x in series)


def build_partitions(df: pd.DataFrame, ratio: float = HISTORICAL_RATIO):
    missing = sorted(set(REQUIRED) - set(df.columns))
    if missing:
        raise ValueError(f"Missing columns: {missing}")
    if not 0 < ratio < 1:
        raise ValueError("ratio must be between 0 and 1")
    if df.empty or df["order_id"].isna().any():
        raise ValueError("Input is empty or order_id contains missing values")
    if df.duplicated(["order_id", "order_item_id"]).any():
        raise ValueError("Duplicate order item keys in clean input")
    if df["order_status"].ne("delivered").any():
        raise ValueError("Only delivered sales are allowed in clean input")
    if df["price"].isna().any() or (pd.to_numeric(df["price"], errors="coerce") < 0).any():
        raise ValueError("Invalid price")

    work = df.copy()
    work["purchase_timestamp"] = pd.to_datetime(work["purchase_timestamp"], errors="raise")
    if work["purchase_timestamp"].isna().any():
        raise ValueError("Missing timestamp")

    # Orders are indivisible. All item records belonging to an order are
    # assigned using the earliest event timestamp observed for that order.
    order_timestamps = (
        work.groupby("order_id", as_index=False)["purchase_timestamp"]
        .min()
        .sort_values(["purchase_timestamp", "order_id"], kind="mergesort")
        .reset_index(drop=True)
    )
    n_orders = len(order_timestamps)
    if n_orders < 2:
        raise ValueError("At least two distinct orders are required")
    historical_orders_count = min(max(round(n_orders * ratio), 1), n_orders - 1)
    historical_ids = set(order_timestamps.iloc[:historical_orders_count]["order_id"])
    historical = work.loc[work["order_id"].isin(historical_ids)].copy()
    replay = work.loc[~work["order_id"].isin(historical_ids)].copy()

    historical = historical.sort_values(
        ["purchase_timestamp", "order_id", "order_item_id"], kind="mergesort"
    ).reset_index(drop=True)
    replay = replay.sort_values(
        ["purchase_timestamp", "order_id", "order_item_id"], kind="mergesort"
    ).reset_index(drop=True)

    # Restore source strings; ensures same schema and portable CSV timestamps.
    for part in (historical, replay):
        part["purchase_timestamp"] = part["purchase_timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
        part["source_seller_matched"] = part["source_seller_matched"].astype(str).str.lower()

    input_ids = set(work["order_id"])
    hist_ids = set(historical["order_id"])
    replay_ids = set(replay["order_id"])
    assert not hist_ids.intersection(replay_ids), "Order overlap"
    assert hist_ids.union(replay_ids) == input_ids, "Orders lost"
    assert len(work) == len(historical) + len(replay), "Rows lost"
    assert list(historical.columns) == list(replay.columns) == list(df.columns), "Schema mismatch"

    input_cents = cents_total(work["price"])
    historical_cents = cents_total(historical["price"])
    replay_cents = cents_total(replay["price"])
    assert input_cents == historical_cents + replay_cents, "Revenue mismatch"
    assert max(pd.to_datetime(historical["purchase_timestamp"])) <= min(pd.to_datetime(replay["purchase_timestamp"])), "Not chronological"

    def money(cents: int) -> str:
        return str(Decimal(cents) / 100)

    report = {
        "status": "PASS",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_file": str(INPUT.relative_to(ROOT)),
        "strategy": "chronological split by distinct order_id (earliest purchase timestamp), 80/20 target",
        "historical_order_ratio_target": ratio,
        "input_rows": len(work),
        "historical_rows": len(historical),
        "replay_rows": len(replay),
        "input_orders": n_orders,
        "historical_orders": len(hist_ids),
        "replay_orders": len(replay_ids),
        "historical_row_ratio_actual": round(len(historical) / len(work), 6),
        "order_overlap_count": 0,
        "columns": list(df.columns),
        "input_revenue_brl": money(input_cents),
        "historical_revenue_brl": money(historical_cents),
        "replay_revenue_brl": money(replay_cents),
        "historical_max_purchase": historical["purchase_timestamp"].max(),
        "replay_min_purchase": replay["purchase_timestamp"].min(),
        "checks": {
            "all_rows_accounted_for": True,
            "orders_disjoint_and_complete": True,
            "revenue_exact_to_cent": True,
            "same_schema": True,
            "chronological_boundary": True,
        },
    }
    return historical, replay, report


def main():
    if not INPUT.is_file():
        raise FileNotFoundError(f"Missing {INPUT}. Run Phase 4 first.")
    df = pd.read_csv(INPUT, dtype={"order_id": "string", "product_id": "string", "seller_id": "string"}, low_memory=False)
    historical, replay, report = build_partitions(df)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    historical.to_csv(HISTORICAL, index=False)
    replay.to_csv(REPLAY, index=False)
    REPORT.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print("[PHASE 6 PARTITION PASS]")
    for key in ["input_rows", "historical_rows", "replay_rows", "input_orders", "historical_orders", "replay_orders", "order_overlap_count", "input_revenue_brl", "historical_revenue_brl", "replay_revenue_brl"]:
        print(f"{key}: {report[key]}")
    print(f"Saved: {HISTORICAL}\nSaved: {REPLAY}\nReport: {REPORT}")


if __name__ == "__main__":
    main()
