"""Historical batch outputs. No raw CSV processing in the serving layer."""
from pathlib import Path
import sys
import streamlit as st
import plotly.express as px

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.dashboard.components import adapter_sidebar, metric, show_result, status_line
from src.dashboard.data_adapter import brl

st.set_page_config(page_title="RetailPulse | Historical", layout="wide")
adapter = adapter_sidebar()
st.title("Historical sales")
status_line(adapter)
summary = adapter.batch_summary()
if show_result(summary, "Sales summary"):
    d = summary.data
    cols = st.columns(4)
    with cols[0]: metric("Sales value (BRL)", brl(d["revenue_cents"]))
    with cols[1]: metric("Orders", f'{d["total_orders"]:,}')
    with cols[2]: metric("Items sold", f'{d["items_sold"]:,}')
    with cols[3]: metric("Average Order Value", brl(d["aov_cents"]))

views = [
    ("monthly", "Monthly sales", "sales_month", "line"),
    ("category", "Sales by category", "category", "bar"),
    ("regional", "Sales by region", "customer_state", "bar"),
    ("product", "Top products", "product_id", "bar"),
    ("segment", "Sales by seller segment", "business_segment", "bar"),
]
for name, title, key, typ in views:
    st.subheader(title)
    result = adapter.batch_table(name)
    if not show_result(result, title):
        continue
    df = result.data.copy()
    if df.empty:
        st.info("Tidak ada data pada output ini")
        continue
    df["Sales (BRL)"] = df["revenue_cents"] / 100.0  # Presentation only; Hadoop already computed totals
    if typ == "line":
        df = df.sort_values(key)
        fig = px.line(df, x=key, y="Sales (BRL)", markers=True)
    else:
        df = df.sort_values("revenue_cents", ascending=False).head(10)
        fig = px.bar(df, x=key, y="Sales (BRL)")
    st.plotly_chart(fig, use_container_width=True)
    with st.expander("Lihat agregat sumber"):
        st.dataframe(result.data, use_container_width=True, hide_index=True)


st.subheader("Hadoop validation")
validation = adapter.batch_validation()
if show_result(validation, "Batch validation report"):
    report = validation.data
    checks = report.get("checks")
    if isinstance(checks, dict) and checks:
        for name, passed in checks.items():
            st.write(f"{'✅' if passed is True else '❌'} {name}")
        summary_ok = report.get("status") == "PASS" and all(v is True for v in checks.values())
        st.write("Reported validation: " + ("PASS" if summary_ok else "FAIL / inconsistent"))
    else:
        st.warning("Checks tidak tersedia atau format tidak valid")
    st.caption("Status berasal dari laporan Member 2, bukan eksekusi ulang Hadoop.")
    with st.expander("Validation report JSON"):
        st.json(report)
