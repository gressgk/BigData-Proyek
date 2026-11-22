
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw"

DATASETS = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "categories": "product_category_name_translation.csv",
    "closed_deals": "olist_closed_deals_dataset.csv",
}

def explore_dataset(name, filename):
    path = RAW_DIR / filename

    if not path.exists():
        print(f"[MISSING] {filename}")
        return

    df = pd.read_csv(path)

    print(f"\n{'=' * 50}")
    print(f"DATASET: {name}")
    print(f"{'=' * 50}")

    print(f"Rows: {len(df)}")
    print(f"Columns: {len(df.columns)}")

    print("\nColumn names:")
    print(df.columns.tolist())

    print("\nFirst 5 rows:")
    print(df.head())

    print("\nMissing values:")
    print(df.isna().sum())

    print("\nDuplicate rows:")
    print(df.duplicated().sum())

    print("\nData types:")
    print(df.dtypes)

def main():
    for name, filename in DATASETS.items():
        explore_dataset(name, filename)

if __name__ == "__main__":
    main()
