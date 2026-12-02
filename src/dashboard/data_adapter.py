"""Read-only serving adapters for RetailPulse's agreed CSV/JSON output contract.

Historical and replay are distinct data streams and MUST NOT be summed.
Money fields are integer Brazilian-real cents; shipping is excluded from sales.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pandas as pd


ROOT = Path(__file__).resolve().parents[2]

BATCH_FILES: dict[str, tuple[str, tuple[str, ...]]] = {
    "category": ("category_sales.csv", ("category", "revenue_cents", "items_sold")),
    "monthly": ("monthly_sales.csv", ("sales_month", "revenue_cents", "items_sold")),
    "product": ("product_sales.csv", ("product_id", "revenue_cents", "items_sold")),
    "regional": ("regional_sales.csv", ("customer_state", "revenue_cents", "items_sold")),
    "segment": ("seller_segment_sales.csv", ("business_segment", "revenue_cents", "items_sold")),
}


@dataclass
class Result:
    path: Path
    data: Any = None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and self.data is not None


def brl(cents: int | float | str) -> str:
    """Render already-aggregated integer cents; don't sum shipping or raw records."""
    cents_int = int(cents)
    sign = "-" if cents_int < 0 else ""
    whole, fraction = divmod(abs(cents_int), 100)
    return f"{sign}R$ {whole:,.0f}.{fraction:02d}"


class DataAdapter:
    def __init__(self, root: str | Path = ROOT, use_mock: bool = False, use_bryan: bool = False):
        self.root = Path(root)
        self.use_mock = bool(use_mock)
        self.use_bryan = bool(use_bryan) and not self.use_mock
        self.mock = self.root / "data" / "samples" / "member4_mock"
        self.batch_dir = (self.mock / "batch") if use_mock else self.root / os.environ.get(
            "RETAILPULSE_BATCH_DIR", "outputs/batch"
        )
        if self.use_bryan:
            self.batch_dir = self.root / "data/samples/member4_bryan"
        self.streaming_dir = (self.mock / "streaming") if use_mock else self.root / os.environ.get(
            "RETAILPULSE_STREAM_DIR", "outputs/streaming"
        )
        self.quality_path = (self.mock / "data_quality_report.json") if use_mock else self.root / os.environ.get(
            "RETAILPULSE_QUALITY_REPORT", "data/processed/data_quality_report.json"
        )

    def read_json(self, path: Path, required: tuple[str, ...] = ()) -> Result:
        if not path.is_file():
            return Result(path, error="File belum tersedia")
        try:
            with path.open(encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                raise ValueError("harus berupa JSON object")
            missing = [k for k in required if k not in data]
            if missing:
                raise ValueError("field wajib hilang: " + ", ".join(missing))
            for key in ("revenue_cents", "aov_cents", "total_orders", "items_sold", "items_received"):
                if key in data and (not isinstance(data[key], int) or isinstance(data[key], bool) or data[key] < 0):
                    raise ValueError(f"{key} wajib integer >= 0")
            return Result(path, data=data)
        except (OSError, UnicodeError, ValueError, TypeError, json.JSONDecodeError) as exc:
            return Result(path, error=f"JSON tidak valid: {exc}")

    def read_csv(self, path: Path, required: tuple[str, ...]) -> Result:
        if not path.is_file():
            return Result(path, error="File belum tersedia")
        try:
            df = pd.read_csv(path, encoding="utf-8", dtype={required[0]: "string"})
            missing = sorted(set(required) - set(df.columns))
            if missing:
                raise ValueError("kolom wajib hilang: " + ", ".join(missing))
            for field in ("revenue_cents", "items_sold", "items_received"):
                if field in df.columns:
                    numbers = pd.to_numeric(df[field], errors="raise")
                    if numbers.isna().any() or (numbers < 0).any() or (numbers % 1 != 0).any():
                        raise ValueError(f"{field} wajib integer >= 0")
                    df[field] = numbers.astype("int64")
            if df[required[0]].isna().any():
                raise ValueError(f"{required[0]} tidak boleh null")
            return Result(path, data=df)
        except (OSError, UnicodeError, ValueError, TypeError, pd.errors.ParserError) as exc:
            return Result(path, error=f"CSV tidak valid: {exc}")

    @staticmethod
    def to_cents(value):
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            raise ValueError("BRL harus angka")
        v = Decimal(str(value)) * 100
        if not v.is_finite() or v < 0 or v != v.to_integral_value():
            raise ValueError("BRL harus non-negatif dengan maksimal dua desimal")
        return int(v)

    def historical_json(self):
        return self.read_json(self.batch_dir / "historical_metrics.json", ("source", "data_scope", "currency", "summary"))

    def batch_summary(self) -> Result:
        path = self.batch_dir / "historical_metrics.json"
        if not path.exists():
            return self.read_json(self.batch_dir / "sales_summary.json", required=("revenue_cents", "total_orders", "items_sold", "aov_cents"))
        res = self.historical_json()
        if not res.ok: return res
        try:
            d = res.data
            if d["currency"] != "BRL" or d["data_scope"] != "historical":
                raise ValueError("currency/scope tidak sesuai")
            a = d["summary"]
            for k in ("total_orders", "items_sold"):
                if type(a[k]) is not int or a[k] < 0: raise ValueError(k + " tidak valid")
            return Result(path, {"revenue_cents":self.to_cents(a["total_revenue"]), "aov_cents":self.to_cents(a["average_order_value"]), "total_orders":a["total_orders"], "items_sold":a["items_sold"]})
        except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
            return Result(path, error=f"Historical JSON tidak valid: {exc}")

    def batch_table(self, name: str) -> Result:
        if name not in BATCH_FILES: raise ValueError("Unknown batch table: " + name)
        filename, columns = BATCH_FILES[name]
        path = self.batch_dir / "historical_metrics.json"
        if not path.exists(): return self.read_csv(self.batch_dir / filename, columns)
        res = self.historical_json()
        if not res.ok: return res
        if res.data["currency"] != "BRL" or res.data["data_scope"] != "historical":
            return Result(path, error="currency/scope tidak sesuai")
        field = {"monthly":"monthly_revenue", "category":"category_revenue", "regional":"regional_revenue", "product":"product_revenue", "segment":"seller_segment_revenue"}[name]
        if field not in res.data:
            return Result(path, error=f"{field} belum disediakan dalam snapshot Hadoop")
        try:
            values = res.data[field]
            if not isinstance(values, dict): raise ValueError("agregat harus object")
            rows = [{columns[0]: k, "revenue_cents":self.to_cents(v)} for k,v in values.items()]
            return Result(path, pd.DataFrame(rows, columns=[columns[0], "revenue_cents"]))
        except (TypeError, ValueError, InvalidOperation) as exc:
            return Result(path, error=f"Agregat tidak valid: {exc}")

    def batch_validation(self) -> Result:
        return self.read_json(self.batch_dir / "validation_report.json", ("status", "checks"))

    def live_summary(self) -> Result:
        return self.read_json(
            self.streaming_dir / "live_metrics.json",
            required=("revenue_cents", "items_received", "updated_at"),
        )

    def live_table(self, name: str) -> Result:
        # The PDF defines record fields but not the outer JSON collection shape.
        # Accept a bare array OR a named collection, never invent an aggregation.
        specs = {
            "category": ("trending_categories.json", "categories", ("category", "revenue_cents", "items_received")),
            "window": ("window_metrics.json", "windows", ("window_start", "window_end", "items_received")),
        }
        if name not in specs:
            raise ValueError("Unknown streaming table: " + name)
        filename, collection, fields = specs[name]
        path = self.streaming_dir / filename
        if not path.is_file():
            return Result(path, error="File belum tersedia")
        try:
            with path.open(encoding="utf-8") as f:
                payload = json.load(f)
            if isinstance(payload, dict):
                rows = payload.get(collection)
            else:
                rows = payload
            if not isinstance(rows, list):
                raise ValueError(f"gunakan array JSON atau object dengan array '{collection}'")
            df = pd.DataFrame(rows, columns=fields) if not rows else pd.DataFrame(rows)
            missing = sorted(set(fields) - set(df.columns))
            if missing:
                raise ValueError("field record hilang: " + ", ".join(missing))
            for field in ("revenue_cents", "items_received"):
                if field in df.columns:
                    nums = pd.to_numeric(df[field], errors="raise")
                    if nums.isna().any() or (nums < 0).any() or (nums % 1 != 0).any():
                        raise ValueError(f"{field} wajib integer >= 0")
                    df[field] = nums.astype("int64")
            return Result(path, data=df)
        except (OSError, UnicodeError, ValueError, TypeError, json.JSONDecodeError) as exc:
            return Result(path, error=f"Streaming JSON tidak valid: {exc}")

    def quality_report(self) -> Result:
        return self.read_json(self.quality_path, required=(
            "input_rows", "valid_rows", "rejected_rows", "duplicate_removed", "excluded_rows", "join_coverage"
        ))
