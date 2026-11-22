"""RetailPulse phase 2: EDA and data quality profiling.
Run from repository root: python src/etl/analyze.py
Requires pandas and six CSV files in data/raw/.
No raw input data is modified.
"""
from pathlib import Path
import json
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / 'data' / 'raw'
OUT = ROOT / 'outputs' / 'eda'
DOCS = ROOT / 'docs'
FILES = {
    'orders': 'olist_orders_dataset.csv',
    'order_items': 'olist_order_items_dataset.csv',
    'products': 'olist_products_dataset.csv',
    'customers': 'olist_customers_dataset.csv',
    'categories': 'product_category_name_translation.csv',
    'closed_deals': 'olist_closed_deals_dataset.csv',
}
KEYS = {
    'orders': ['order_id'],
    'order_items': ['order_id', 'order_item_id'],
    'products': ['product_id'],
    'customers': ['customer_id'],
    'categories': ['product_category_name'],
    # seller_id must be checked; don't assume one closed deal per seller
    'closed_deals': ['mql_id'],
}
RELATIONS = [
    ('order_items', 'order_id', 'orders', 'order_id'),
    ('order_items', 'product_id', 'products', 'product_id'),
    ('orders', 'customer_id', 'customers', 'customer_id'),
    ('products', 'product_category_name', 'categories', 'product_category_name'),
    ('order_items', 'seller_id', 'closed_deals', 'seller_id'),
]

def report():
    OUT.mkdir(parents=True, exist_ok=True)
    DOCS.mkdir(parents=True, exist_ok=True)
    absent = [file for file in FILES.values() if not (RAW / file).is_file()]
    if absent:
        raise FileNotFoundError('Missing in data/raw/: ' + ', '.join(absent))

    dfs = {name: pd.read_csv(RAW / fname, low_memory=False) for name, fname in FILES.items()}
    summary, cols, relations = [], [], []
    for name, df in dfs.items():
        keys = KEYS[name]
        key_dups = int(df.duplicated(subset=keys).sum())
        summary.append({
            'dataset': name, 'rows': len(df), 'columns': len(df.columns),
            'missing_cells': int(df.isna().sum().sum()),
            'duplicate_full_rows': int(df.duplicated().sum()),
            'duplicate_candidate_keys': key_dups,
            'candidate_key': ' + '.join(keys),
        })
        for col in df.columns:
            cols.append({
                'dataset': name, 'column': col, 'pandas_dtype': str(df[col].dtype),
                'non_null_rows': int(df[col].notna().sum()),
                'missing_rows': int(df[col].isna().sum()),
                'missing_percent': round(float(df[col].isna().mean()) * 100, 2),
                'distinct_non_null': int(df[col].nunique(dropna=True)),
            })

    for left, left_key, right, right_key in RELATIONS:
        left_df, right_df = dfs[left], dfs[right]
        left_vals = left_df[left_key].dropna()
        right_vals = right_df[right_key].dropna()
        matched = left_vals.isin(set(right_vals.unique()))
        relations.append({
            'from': left, 'from_key': left_key, 'to': right, 'to_key': right_key,
            'left_rows_with_key': len(left_vals),
            'left_rows_matching': int(matched.sum()),
            'match_rate_percent': round(100.0 * matched.mean(), 2) if len(left_vals) else 0,
            'right_key_duplicate_rows': int(right_df.duplicated(subset=[right_key]).sum()),
            'right_key_unique': bool(right_df[right_key].is_unique),
        })

    pd.DataFrame(summary).to_csv(OUT / 'dataset_summary.csv', index=False)
    pd.DataFrame(cols).to_csv(OUT / 'column_profile.csv', index=False)
    pd.DataFrame(relations).to_csv(OUT / 'relationship_checks.csv', index=False)

    status_counts = dfs['orders']['order_status'].value_counts(dropna=False).to_dict()
    (OUT / 'order_status_counts.json').write_text(json.dumps(status_counts, indent=2, default=str), encoding='utf-8')

    dictionary = ['# RetailPulse — Data Dictionary (Draft)', '',
                  'Generated from original CSV headers. Business definitions must be reviewed by the team.', '']
    for name, df in dfs.items():
        dictionary += [f'## {name} — {len(df):,} rows', '', '| Column | Pandas dtype | Missing | Meaning (fill manually) |', '|---|---|---:|---|']
        for col in df.columns:
            dictionary.append(f'| `{col}` | `{df[col].dtype}` | {df[col].isna().sum():,} | TBD |')
        dictionary.append('')
    (DOCS / 'data_dictionary.md').write_text('\n'.join(dictionary), encoding='utf-8')

    lines = [
        '# RetailPulse — Initial EDA Report', '',
        'Generated from the six source CSVs; no cleaning or joins have been performed.', '',
        '## Dataset overview', '',
        '| Dataset | Rows | Columns | Full-row duplicates | Candidate-key duplicates |',
        '|---|---:|---:|---:|---:|',
    ]
    for item in summary:
        lines.append(f"| {item['dataset']} | {item['rows']:,} | {item['columns']} | {item['duplicate_full_rows']:,} | {item['duplicate_candidate_keys']:,} |")
    lines += ['', '## Join-key coverage', '',
              '| Left -> Right | Key | Match rate (left non-null rows) | Right key unique? |',
              '|---|---|---:|---|']
    for r in relations:
        lines.append(f"| {r['from']} -> {r['to']} | `{r['from_key']}` | {r['match_rate_percent']:.2f}% | {'Yes' if r['right_key_unique'] else 'No'} |")
    lines += ['', '## Observations and decisions to review', '',
              '- Repeated `order_id` in order_items is normal; inspect composite key (`order_id`, `order_item_id`).',
              '- Check whether `closed_deals.seller_id` is unique before joining; otherwise select/aggregate seller information first.',
              '- Compare which `order_status` values to include in historical revenue; the plan uses delivered orders.',
              '- A missing seller in marketing funnel does not automatically invalidate the order.',
              '- `order_purchase_timestamp` represents historical time, not the time replayed transactions arrive.',
              '- Record cleaning rules and expected effects before implementing transformations.', '',
              '## Output files', '',
              '- `outputs/eda/dataset_summary.csv`',
              '- `outputs/eda/column_profile.csv`',
              '- `outputs/eda/relationship_checks.csv`',
              '- `outputs/eda/order_status_counts.json`',
              '- `docs/data_dictionary.md`', '']
    (DOCS / 'eda_report.md').write_text('\n'.join(lines), encoding='utf-8')
    print('EDA complete. Outputs in outputs/eda/ and docs/.')
    print(pd.DataFrame(summary).to_string(index=False))
    print('\nRelations:')
    print(pd.DataFrame(relations)[['from', 'to', 'match_rate_percent', 'right_key_unique']].to_string(index=False))

if __name__ == '__main__':
    report()
