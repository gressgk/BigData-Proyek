"""Data quality report created by M1, not recomputed here."""
from pathlib import Path
import sys
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.dashboard.components import adapter_sidebar, show_result, status_line, metric

st.set_page_config(page_title="RetailPulse | Data Quality", layout="wide")
adapter = adapter_sidebar()
st.title("ETL data quality")
status_line(adapter)
report = adapter.quality_report()
if show_result(report, "Data quality report"):
    d = report.data
    cols = st.columns(5)
    for col, key, title in zip(cols,
                                ("input_rows", "valid_rows", "rejected_rows", "duplicate_removed", "excluded_rows"),
                                ("Input", "Valid", "Rejected", "Duplicates removed", "Excluded")):
        with col:
            metric(title, f"{d[key]:,}" if isinstance(d.get(key), int) else d.get(key, "—"))
    st.subheader("Seller join coverage")
    coverage = d.get("join_coverage")
    if isinstance(coverage, dict):
        st.json(coverage)
    else:
        st.write(coverage if coverage is not None else "Tidak ada data")
    st.caption("Rejected (invalid) dan excluded (business filter) adalah kondisi berbeda.")
    with st.expander("Laporan ETL lengkap"):
        st.json(d)
