"""End-to-end ETL corruption test in isolated temporary directories.

Run from repository root: python tests/test_data_quality.py
Uses your existing src/etl/clean.py and transform_features.py unchanged.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import shutil
import subprocess
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.etl.corrupt_data import inject_corruption

SOURCE = ROOT / 'data' / 'processed' / 'integrated_sales.csv'
CLEAN_SCRIPT = ROOT / 'src' / 'etl' / 'clean.py'
FEATURE_SCRIPT = ROOT / 'src' / 'etl' / 'transform_features.py'
REPORT_OUTPUT = ROOT / 'outputs' / 'quality' / 'phase5_test_results.json'


def run_case(folder: Path, data: pd.DataFrame) -> dict:
    """Build a temporary mini-project so existing ETL output is never overwritten."""
    etl = folder / 'src' / 'etl'
    processed = folder / 'data' / 'processed'
    etl.mkdir(parents=True)
    processed.mkdir(parents=True)
    shutil.copy2(CLEAN_SCRIPT, etl / 'clean.py')
    shutil.copy2(FEATURE_SCRIPT, etl / 'transform_features.py')
    data.to_csv(processed / 'integrated_sales.csv', index=False)

    for script in ['clean.py', 'transform_features.py']:
        result = subprocess.run(
            [sys.executable, str(etl / script)],
            cwd=folder, capture_output=True, text=True,
        )
        if result.returncode:
            raise RuntimeError(f'{script} failed:\n{result.stdout}\n{result.stderr}')

    report = json.loads((folder / 'outputs' / 'quality' / 'cleaning_report.json').read_text())
    final = pd.read_csv(processed / 'clean_sales.csv', low_memory=False)
    rejected = pd.read_csv(processed / 'rejected_records.csv', low_memory=False)
    return {'report': report, 'clean': final, 'rejected': rejected}


def check(condition: bool, message: str):
    if not condition:
        raise AssertionError(message)
    print('[PASS]', message)


def main():
    for path in [SOURCE, CLEAN_SCRIPT, FEATURE_SCRIPT]:
        if not path.is_file():
            raise FileNotFoundError(f'Required project file not found: {path}')

    source = pd.read_csv(SOURCE, low_memory=False)
    corrupted, spec = inject_corruption(source)
    check(len(corrupted) == len(source) + 6, 'Six corrupt/repairable rows injected')

    with TemporaryDirectory(prefix='retailpulse_phase5_') as tmp:
        base = run_case(Path(tmp) / 'baseline', source)
        test = run_case(Path(tmp) / 'corrupted', corrupted)

    b, t = base['report'], test['report']
    check(t['clean_rows'] - b['clean_rows'] == 2,
          'Two repairable records retained')
    check(t['rejected_invalid_or_duplicate'] - b['rejected_invalid_or_duplicate'] == 4,
          'Four invalid/duplicate records rejected')
    check(t['excluded_non_delivered'] == b['excluded_non_delivered'],
          'Delivered status exclusions unchanged')
    check(t['missing_freight_filled'] - b['missing_freight_filled'] == 1,
          'Missing freight value imputed as zero')
    check(t['input_rows'] == t['clean_rows'] + t['rejected_invalid_or_duplicate']
          + t['excluded_non_delivered'], 'Row-count reconciliation passes')

    clean = test['clean']
    test_prefix = spec['test_prefix']
    freight = clean.loc[clean['order_id'].eq(test_prefix + 'MISSING_FREIGHT')]
    category = clean.loc[clean['order_id'].eq(test_prefix + 'MISSING_CATEGORY')]
    check(len(freight) == 1 and float(freight.iloc[0]['freight_value']) == 0.0,
          'Missing freight record retained with freight_value=0')
    check(len(category) == 1 and category.iloc[0]['category'] == 'Unknown',
          'Missing category record retained with category=Unknown')
    check(clean[['order_id', 'order_item_id']].duplicated().sum() == 0,
          'No duplicate order-item keys in clean output')
    check(clean.isna().sum().sum() == 0, 'No missing values in final 15-column output')
    check(set(clean['order_status']) == {'delivered'}, 'Only delivered sales retained')

    results = {
        'status': 'PASS',
        'baseline': b,
        'corrupted': t,
        'injected_scenarios': [
            'missing_order_id', 'negative_price', 'invalid_timestamp',
            'duplicate_order_item', 'missing_freight', 'missing_category',
        ],
        'delta': {
            'input_rows': t['input_rows'] - b['input_rows'],
            'clean_rows': t['clean_rows'] - b['clean_rows'],
            'rejected_rows': t['rejected_invalid_or_duplicate'] - b['rejected_invalid_or_duplicate'],
            'freight_imputations': t['missing_freight_filled'] - b['missing_freight_filled'],
        },
        'note': 'Tests ran in temporary isolated project folders; original outputs not modified.',
    }
    REPORT_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    REPORT_OUTPUT.write_text(json.dumps(results, indent=2), encoding='utf-8')
    print('\nALL PHASE 5 TESTS PASSED')
    print('Report:', REPORT_OUTPUT)


if __name__ == '__main__':
    main()
