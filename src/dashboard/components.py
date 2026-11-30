"""Shared Streamlit UI widgets. No domain calculations on raw transactions."""
from __future__ import annotations

import os
import streamlit as st

from src.dashboard.data_adapter import DataAdapter, Result, ROOT, brl


def adapter_sidebar() -> DataAdapter:
    with st.sidebar:
        st.header("RetailPulse")
        default = os.environ.get("RETAILPULSE_USE_MOCK", "0") == "1"
        mode = st.radio("Sumber data", ["Pipeline lokal", "Snapshot Bryan", "Mock sintetis"], index=2 if default else 0, key="m4_source")
        mock = mode == "Mock sintetis"
        st.caption(mode)
        st.caption("Historical dan replay adalah dataset berbeda. Tidak dijumlahkan.")
        if st.button("Muat ulang", use_container_width=True):
            st.rerun()
    return DataAdapter(ROOT, use_mock=mock, use_bryan=mode == "Snapshot Bryan")


def show_result(result: Result, label: str) -> bool:
    if not result.ok:
        st.warning(f"**{label}**: {result.error}. Path: `{result.path}`")
        return False
    return True


def metric(label: str, value: object) -> None:
    st.metric(label, value if value is not None else "—")


def status_line(adapter: DataAdapter) -> None:
    if adapter.use_mock:
        st.info("**DEMO / MOCK DATA** — seluruh nilai di halaman ini sintetis. Jangan pakai sebagai bukti hasil processing.")
    elif adapter.use_bryan:
        st.info("Historical/validasi: snapshot Hadoop dari Bryan. Streaming dan ETL: file pipeline lokal bila tersedia, bukan bagian snapshot.")
    else:
        st.caption("Data dari output pipeline lokal. Dashboard tidak menghitung ulang hasil dari raw CSV.")
