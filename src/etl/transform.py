
from pathlib import Path
from extract import extract_data

ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = ROOT / "data" / "processed"


def safe_join(left, right, key, name):
    before = len(left)

    result = left.merge(
        right,
        on=key,
        how="left",
        validate="many_to_one",
    )

    after = len(result)

    if before != after:
        raise ValueError(
            f"{name}: row count changed "
            f"from {before} to {after}"
        )

    print(f"[JOIN OK] {name}: {after:,} rows")
    return result


def integrate_data():
    data = extract_data()

    # Order Items = base table
    df = data["order_items"].copy()

    # Join Orders
    df = safe_join(
        df,
        data["orders"],
        "order_id",
        "Orders",
    )

    # Join Products
    df = safe_join(
        df,
        data["products"],
        "product_id",
        "Products",
    )

    # Join Customers
    df = safe_join(
        df,
        data["customers"],
        "customer_id",
        "Customers",
    )

    # Join Product Category Translation
    df = safe_join(
        df,
        data["categories"],
        "product_category_name",
        "Categories",
    )

    # Join Closed Deals (supporting data)
    df = safe_join(
        df,
        data["closed_deals"],
        "seller_id",
        "Closed Deals",
    )

    # Final integrity check
    expected_rows = len(data["order_items"])

    assert len(df) == expected_rows, (
        "Integrated data has unexpected row count"
    )

    assert not df.duplicated(
        subset=["order_id", "order_item_id"]
    ).any(), "Duplicate order items detected"

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_path = OUTPUT_DIR / "integrated_sales.csv"
    df.to_csv(output_path, index=False)

    print("\n[INTEGRATION COMPLETE]")
    print(f"Rows: {len(df):,}")
    print(f"Columns: {len(df.columns)}")
    print(f"Saved to: {output_path}")

    return df


if __name__ == "__main__":
    integrate_data()
