
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw"

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "categories": "product_category_name_translation.csv",
    "closed_deals": "olist_closed_deals_dataset.csv",
}

def extract_data():
    datasets = {}

    for name, filename in FILES.items():
        path = RAW_DIR / filename

        if not path.is_file():
            raise FileNotFoundError(
                f"Missing dataset: {path}"
            )

        df = pd.read_csv(path)
        datasets[name] = df

        print(
            f"[EXTRACT] {name}: "
            f"{len(df):,} rows, "
            f"{len(df.columns)} columns"
        )

    return datasets


if __name__ == "__main__":
    extract_data()
