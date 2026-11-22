"""Create six controlled data-quality cases without modifying source files."""
import pandas as pd


def inject_corruption(source: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    required = {
        'order_id', 'order_item_id', 'product_id', 'seller_id',
        'price', 'freight_value', 'order_status', 'order_purchase_timestamp',
        'product_category_name', 'product_category_name_english',
    }
    missing = required - set(source.columns)
    if missing:
        raise ValueError(f'Missing required source columns: {sorted(missing)}')

    candidates = source.loc[
        source['order_status'].eq('delivered')
        & source[['order_id', 'order_item_id', 'product_id', 'seller_id',
                  'price', 'order_purchase_timestamp']].notna().all(axis=1)
    ]
    if candidates.empty:
        raise ValueError('No valid delivered row found to construct test cases')

    base = candidates.iloc[0].copy()
    prefix = 'RP_PHASE5_TEST_'
    if source['order_id'].astype(str).str.startswith(prefix).any():
        raise ValueError('Test-order prefix already present in source')

    extra = []

    def new_row(label: str):
        row = base.copy()
        row['order_id'] = prefix + label
        row['order_item_id'] = 1
        return row

    row = new_row('MISSING_ID')
    row['order_id'] = None
    extra.append(row)

    row = new_row('NEGATIVE_PRICE')
    row['price'] = -99.0
    extra.append(row)

    row = new_row('BAD_DATE')
    row['order_purchase_timestamp'] = 'invalid-date'
    extra.append(row)

    # An exact clone of an existing item: should be quarantined as a duplicate.
    extra.append(base.copy())

    row = new_row('MISSING_FREIGHT')
    row['freight_value'] = None
    extra.append(row)

    row = new_row('MISSING_CATEGORY')
    row['product_category_name'] = None
    row['product_category_name_english'] = None
    extra.append(row)

    corrupted = pd.concat([source, pd.DataFrame(extra)], ignore_index=True)
    return corrupted, {
        'injected_rows': 6,
        'expected_additional_rejected': 4,
        'expected_additional_clean': 2,
        'expected_additional_excluded': 0,
        'test_prefix': prefix,
    }
