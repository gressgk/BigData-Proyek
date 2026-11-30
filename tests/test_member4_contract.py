"""Member 4 contract checks. Run: python -m pytest -q tests/test_integration.py"""
import json
from pathlib import Path

from src.dashboard.data_adapter import DataAdapter, brl


def test_mock_contract_is_complete():
    adapter = DataAdapter(use_mock=True)
    assert adapter.batch_summary().ok
    assert adapter.live_summary().ok
    assert adapter.quality_report().ok
    assert all(adapter.batch_table(k).ok for k in ("category", "monthly", "product", "regional", "segment"))
    assert all(adapter.live_table(k).ok for k in ("category", "window"))


def test_missing_files_do_not_crash(tmp_path):
    adapter = DataAdapter(root=tmp_path)
    assert adapter.batch_summary().error == "File belum tersedia"
    assert adapter.live_summary().error == "File belum tersedia"
    assert adapter.quality_report().error == "File belum tersedia"


def test_invalid_summary_is_rejected(tmp_path):
    out = tmp_path / "outputs" / "batch"
    out.mkdir(parents=True)
    (out / "sales_summary.json").write_text('{"revenue_cents": -20}', encoding="utf-8")
    adapter = DataAdapter(root=tmp_path)
    assert not adapter.batch_summary().ok


def test_invalid_csv_is_rejected(tmp_path):
    out = tmp_path / "outputs" / "batch"
    out.mkdir(parents=True)
    (out / "category_sales.csv").write_text("category,revenue_cents,items_sold\nA,-2,1\n", encoding="utf-8")
    assert not DataAdapter(root=tmp_path).batch_table("category").ok


def test_live_json_collections_are_validated(tmp_path):
    out = tmp_path / "outputs" / "streaming"
    out.mkdir(parents=True)
    (out / "trending_categories.json").write_text(json.dumps({"categories": [{"category": "A", "revenue_cents": 900, "items_received": 2}]}), encoding="utf-8")
    assert DataAdapter(root=tmp_path).live_table("category").ok
    (out / "trending_categories.json").write_text('{"unexpected": []}', encoding="utf-8")
    assert not DataAdapter(root=tmp_path).live_table("category").ok


def test_mock_and_actual_are_never_silently_mixed(tmp_path):
    adapter = DataAdapter(root=tmp_path, use_mock=False)
    assert not adapter.batch_summary().ok
    assert not adapter.live_summary().ok


def test_cents_format_not_freight_and_no_rounding():
    assert brl(12990) == "R$ 129.90"
    assert brl(1) == "R$ 0.01"
    assert brl(0) == "R$ 0.00"
