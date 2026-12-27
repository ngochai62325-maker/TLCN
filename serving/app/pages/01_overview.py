"""Trang 1: Tổng quan Lakehouse & Kiểm kê 17 bảng `iceberg.bi_serving`."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from ui.cache import (
    cached_forecast_future_2026,
    cached_inventory,
    cached_nso_annual,
    cached_trade_bilateral,
    cached_wb_benchmark,
    get_config,
    run_safe_query,
)
from ui.components import fmt_int, fmt_num, render_dataframe, render_download_csv, render_guardrail_note

_GROUP_LABELS = {
    "Phân tích Gold (v_*)": "Phân tích Gold",
    "Dự báo giá gạo (forecast_*)": "Dự báo giá gạo",
}

cfg = get_config()
st.title("Tổng quan TLCN Rice Lakehouse")
st.caption(
    f"Kiểm kê trực tiếp `{cfg.trino_catalog}.{cfg.trino_schema}` qua Trino "
    "(11 bảng phân tích Gold `v_*` + 6 bảng dự báo giá gạo `forecast_*`)."
)

inv = run_safe_query(cached_inventory)
if inv is None:
    st.stop()

ready_count = int((inv["status"] == "Sẵn sàng").sum()) if not inv.empty else 0
total_tables = len(inv)
total_rows = int(pd.to_numeric(inv["row_count"], errors="coerce").fillna(0).sum()) if not inv.empty else 0

nso = run_safe_query(cached_nso_annual)
wb = run_safe_query(cached_wb_benchmark, series_group="Gạo chuẩn quốc tế")
trade = run_safe_query(cached_trade_bilateral, direction="export")
fc26 = run_safe_query(cached_forecast_future_2026, strategy="direct")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Bảng bi_serving sẵn sàng", f"{ready_count}/{total_tables}", fmt_int(total_rows, " dòng"))

if nso is not None and not nso.empty:
    valid_nso = nso.dropna(subset=["production_t"]).sort_values("year")
    if not valid_nso.empty:
        latest_nso = valid_nso.iloc[-1]
        c2.metric(
            f"Sản lượng lúa VN ({int(latest_nso['year'])})",
            fmt_num(latest_nso["production_t"] / 1e6, 2, " triệu tấn"),
            "Nguồn: NSO V06.12",
        )
    else:
        c2.metric("Sản lượng lúa VN", "—")
else:
    c2.metric("Sản lượng lúa VN", "—")

if wb is not None and not wb.empty:
    vn5 = wb[(wb["series_code"] == "rice_viet_namese_5") & wb["price_usd_t"].notna()].sort_values("month_key")
    if not vn5.empty:
        last_vn5 = vn5.iloc[-1]
        mk = str(int(last_vn5["month_key"]))
        c3.metric(
            f"Giá gạo VN 5% ({mk[4:6]}/{mk[:4]})",
            fmt_num(last_vn5["price_usd_t"], 1, " USD/tấn"),
            fmt_num(last_vn5["monthly_change_pct"], 1, "% MoM") if pd.notna(last_vn5["monthly_change_pct"]) else None,
        )
    else:
        c3.metric("Giá gạo VN 5%", "—")
else:
    c3.metric("Giá gạo VN 5%", "—")

if trade is not None and not trade.empty:
    latest_yr = int(trade["year"].max())
    yr_exp = trade[trade["year"] == latest_yr]["value_usd"].dropna().sum()
    c4.metric(
        f"Kim ngạch XK gạo VN ({latest_yr})",
        fmt_num(yr_exp / 1e9, 2, " tỷ USD"),
        "FAOSTAT song phương (CPC 23161.02)",
    )
elif fc26 is not None and not fc26.empty:
    sarimax_26 = fc26[fc26["model_name"] == "sarimax_exog"].sort_values("horizon")
    if not sarimax_26.empty:
        c4.metric(
            "Dự báo SARIMAX (01/2026)",
            fmt_num(sarimax_26.iloc[0]["predicted_usd_t"], 1, " USD/tấn"),
        )
    else:
        c4.metric("Kim ngạch XK gạo VN", "—")
else:
    c4.metric("Kim ngạch XK gạo VN", "—")

st.divider()
st.subheader("Trạng thái 17 bảng phục vụ (`iceberg.bi_serving`)")

inv_display = inv.copy()
inv_display["group_vi"] = inv_display["group"].map(lambda g: _GROUP_LABELS.get(g, g))
group_options = sorted(inv_display["group_vi"].unique().tolist())

f_group = st.multiselect(
    "Lọc nhóm bảng",
    options=group_options,
    default=group_options,
)
inv_view = inv_display[inv_display["group_vi"].isin(f_group)].copy() if f_group else inv_display.copy()

render_dataframe(
    inv_view,
    column_order=["table_name", "group_vi", "status", "row_count"],
    column_config={
        "table_name": st.column_config.TextColumn("Tên bảng", width="medium"),
        "group_vi": st.column_config.TextColumn("Nhóm", width="small"),
        "status": st.column_config.TextColumn("Trạng thái", width="small"),
        "row_count": st.column_config.NumberColumn("Số dòng", format="%,d", width="small"),
    },
)
render_download_csv(inv_view.drop(columns=["group_vi"]), "bi_serving_inventory.csv", key="dl_inventory")
render_guardrail_note(
    "Mọi trang đều tách riêng cấp địa lý (tỉnh/vùng/quốc gia), niên vụ (USDA MY) với năm dương lịch (NSO/FAO), "
    "không cộng dồn tồn kho qua thời gian và dùng tỷ số của tổng cặp hợp lệ cho năng suất/đơn giá gia quyền."
)
