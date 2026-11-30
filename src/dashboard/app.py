"""Entry point: python -m streamlit run src/dashboard/app.py"""
from pathlib import Path
import sys
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.dashboard.components import adapter_sidebar, status_line

st.set_page_config(page_title="RetailPulse | Home", page_icon="🛒", layout="wide")
adapter = adapter_sidebar()
st.title("RetailPulse")
st.subheader("Historical & Near Real-Time Retail Sales Intelligence")
status_line(adapter)
st.markdown("""
Gunakan menu **Pages** di sidebar untuk membuka:

- **Historical** — KPI sales, orders, items, AOV, tren bulanan, kategori, produk, wilayah, dan segmen seller.
- **Simulated Live** — snapshot Spark, kategori terbaru, dan event per 30 detik.
- **Data Quality** — ringkasan laporan kualitas ETL.

**Cara membaca angka:** Sales menggunakan `SUM(price_cents) / 100` dalam BRL, tanpa freight.
Historical dan simulated live adalah dua tampilan berbeda; tidak dijumlahkan.
""")
st.subheader("Status integrasi")
checks = [
    ("Batch summary", adapter.batch_summary()),
    ("Hadoop validation", adapter.batch_validation()),
    ("Streaming summary", adapter.live_summary()),
    ("Data quality", adapter.quality_report()),
]
for name, res in checks:
    st.write(("✅" if res.ok else "⚠️") + f" **{name}:** " + ("tersedia" if res.ok else str(res.error)))
