
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "processed"


def transform_features():
    path = DATA_DIR / "clean_stage.csv"

    if not path.exists():
        raise FileNotFoundError(
            "Run clean.py first."
        )

    df = pd.read_csv(path, low_memory=False)

    # 1. Parse timestamp.
    df["purchase_timestamp"] = pd.to_datetime(
        df["purchase_timestamp"],
        errors="raise"
    )

    # 2. Category standardization.
    df["category"] = df[
        "product_category_name_english"
    ].fillna(df["product_category_name"])

    df["category"] = (
        df["category"]
        .fillna("Unknown")
        .astype(str)
        .str.strip()
        .replace("", "Unknown")
    )

    # 3. Marketing enrichment.
    df["source_seller_matched"] = (
        df["mql_id"].notna()
    )

    df["business_segment"] = (
        df["business_segment"]
        .fillna("Unknown")
        .astype(str)
        .str.strip()
        .replace("", "Unknown")
    )

    # 4. Date augmentation.
    df["sales_month"] = (
        df["purchase_timestamp"].dt.strftime("%Y-%m")
    )

    df["sales_hour"] = (
        df["purchase_timestamp"].dt.hour
    )

    # 5. Financial augmentation.
    # Revenue = price; gross amount includes shipping.
    df["gross_amount"] = (
        df["price"] + df["freight_value"]
    ).round(2)

    # 6. Select analytical features.
    selected_columns = [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "category",
        "business_segment",
        "customer_state",
        "purchase_timestamp",
        "sales_month",
        "sales_hour",
        "price",
        "freight_value",
        "gross_amount",
        "order_status",
        "source_seller_matched",
    ]

    df = df[selected_columns].copy()

    # 7. Integrity checks.
    assert df[
        ["order_id", "order_item_id"]
    ].duplicated().sum() == 0

    assert df["price"].notna().all()
    assert (df["price"] >= 0).all()
    assert df["purchase_timestamp"].notna().all()
    assert df["order_status"].eq("delivered").all()

    output = DATA_DIR / "clean_sales.csv"
    df.to_csv(output, index=False)

    print("\n[TRANSFORMATION COMPLETE]")
    print(f"Rows: {len(df):,}")
    print(f"Columns: {len(df.columns)}")
    print(f"Revenue (BRL): {df['price'].sum():,.2f}")
    print(f"Output: {output}")

    return df


if __name__ == "__main__":
    transform_features()
