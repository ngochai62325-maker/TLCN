"""Entrypoint Streamlit đa trang đọc trực tiếp từ `iceberg.bi_serving` qua Trino."""
from __future__ import annotations

import streamlit as st

from ui.cache import cached_health, get_config

st.set_page_config(
    page_title="TLCN Rice Lakehouse — Dashboard",
    page_icon="🌾",
    layout="wide",
    initial_sidebar_state="expanded",
)

cfg = get_config()

pages = {
    "Tổng quan & Phân tích Gold": [
        st.Page("pages/01_overview.py", title="Tổng quan Lakehouse", icon=":material/dashboard:", default=True),
        st.Page("pages/02_nso_vietnam.py", title="Sản xuất Lúa Việt Nam (NSO)", icon=":material/agriculture:"),
        st.Page("pages/03_fao_global.py", title="Sản xuất Toàn cầu (FAO)", icon=":material/public:"),
        st.Page("pages/04_supply_balance.py", title="Cân đối Cung – Cầu (SUA & PSD)", icon=":material/balance:"),
        st.Page("pages/05_prices.py", title="Giá Quốc tế & Nội địa", icon=":material/payments:"),
        st.Page("pages/06_trade.py", title="Thương mại Song phương VN", icon=":material/local_shipping:"),
    ],
    "Dự báo Giá gạo 1–6T & Kiểm định": [
        st.Page("pages/07_forecast_1step.py", title="Dự báo 1-bước & So sánh Mô hình", icon=":material/show_chart:"),
        st.Page("pages/08_forecast_multi_horizon.py", title="Đa bước 1–6T, 2026 & DQ19", icon=":material/verified:"),
    ],
}

with st.sidebar:
    st.markdown("### TLCN Rice Lakehouse")
    st.caption(f"Nguồn: `{cfg.trino_catalog}.{cfg.trino_schema}` qua Trino")

    try:
        health = cached_health()
        ready = len(health["existing_tables"])
        total = health["total_expected"]
        if ready == total:
            st.success(f"Trino sẵn sàng: {ready}/{total} bảng", icon=":material/check_circle:")
        else:
            st.warning(f"Trino kết nối: {ready}/{total} bảng sẵn sàng", icon=":material/warning:")
    except Exception:
        st.error("Trino chưa kết nối", icon=":material/error:")

    if st.button("Làm mới dữ liệu (Xóa cache)", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.divider()
    st.caption("Cache tự làm mới sau 5 phút để bảo vệ RAM Trino (`192MB/query`).")

nav = st.navigation(pages)
nav.run()
