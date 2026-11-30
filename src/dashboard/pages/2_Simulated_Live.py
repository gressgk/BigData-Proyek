"""Display Spark snapshots; refresh does not restart Spark or replay events."""
from pathlib import Path
import sys
import streamlit as st
import plotly.express as px

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.dashboard.components import adapter_sidebar, show_result, status_line, metric
from src.dashboard.data_adapter import brl

st.set_page_config(page_title="RetailPulse | Simulated Live", layout="wide")
adapter = adapter_sidebar()
st.title("Simulated live monitoring")
status_line(adapter)
st.caption("Replay transaksi historis; bukan feed transaksi e-commerce sungguhan. Pembaruan otomatis setiap 5 detik.")

@st.fragment(run_every="5s")
def live_view():
    adapter_local = adapter
    dres = adapter_local.live_summary()
    if show_result(dres, "Live metrics"):
        d = dres.data
        a, b, c = st.columns(3)
        with a: metric("Simulated sales (BRL)", brl(d["revenue_cents"]))
        with b: metric("Items received", f'{d["items_received"]:,}')
        with c: metric("Last updated (UTC)", str(d.get("updated_at") or "—"))
    st.subheader("Trending categories")
    cat = adapter_local.live_table("category")
    if show_result(cat, "Trending categories"):
        df = cat.data
        if df.empty:
            st.info("Belum ada kategori yang diproses")
        else:
            fig = px.bar(df.sort_values("revenue_cents", ascending=False).head(10),
                         x="category", y="revenue_cents", title="Category revenue (cents)")
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(df, hide_index=True, use_container_width=True)
    st.subheader("Events per 30-second window")
    win = adapter_local.live_table("window")
    if show_result(win, "Window metrics"):
        df = win.data
        if df.empty:
            st.info("Belum ada window yang diproses")
        else:
            fig = px.line(df.sort_values("window_start"), x="window_start", y="items_received", markers=True)
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(df, hide_index=True, use_container_width=True)

live_view()
