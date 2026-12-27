"""Trang 4: Cân đối Cung – Cầu Việt Nam (FAO SUA năm dương lịch & USDA PSD niên vụ)."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from services import labels
from ui.cache import cached_sua_components, cached_usda_psd, run_safe_query
from ui.components import (
    PALETTE,
    fmt_num,
    render_dataframe,
    render_download_csv,
    render_empty_notice,
    render_guardrail_note,
    render_plotly_chart,
)

st.title("Cân đối Cung – Cầu & An ninh Lương thực (Việt Nam)")
st.caption("Tách biệt hoàn toàn năm dương lịch (FAO SUA) và niên vụ canh tác (USDA PSD).")

tab_sua, tab_psd = st.tabs(["FAOSTAT SUA (Năm dương lịch 2010–2023)", "USDA PSD (Niên vụ 1960–2025)"])

with tab_sua:
    y_range = st.slider("Khoảng năm dương lịch", min_value=2010, max_value=2023, value=(2010, 2023), key="sua_years")
    sua = run_safe_query(cached_sua_components, y_range[0], y_range[1])
    if sua is None:
        st.stop()
    if sua.empty:
        render_empty_notice()
    else:
        focus_y = st.selectbox(
            "Năm xem cơ cấu cân đối",
            options=sorted(sua["year"].unique().tolist(), reverse=True),
            key="sua_focus_year",
        )
        yr_sua = sua[sua["year"] == focus_y].copy()

        def _val(code: str):
            row = yr_sua[yr_sua["element_code"] == code]
            return float(row["value_t"].iloc[0]) if not row.empty and pd.notna(row["value_t"].iloc[0]) else None

        k1, k2, k3, k4 = st.columns(4)
        k1.metric(f"Sản xuất gạo ({focus_y})", fmt_num((_val("5510") or 0) / 1e6, 2, " triệu tấn") if _val("5510") is not None else "—")
        k2.metric(f"Tiêu dùng lương thực ({focus_y})", fmt_num((_val("5141") or 0) / 1e6, 2, " triệu tấn") if _val("5141") is not None else "—")
        k3.metric(f"Tồn kho đầu kỳ ({focus_y})", fmt_num((_val("5113") or 0) / 1e6, 2, " triệu tấn") if _val("5113") is not None else "—")
        k4.metric(f"Biến động tồn kho ({focus_y})", fmt_num((_val("5071") or 0) / 1e6, 2, " triệu tấn") if _val("5071") is not None else "—")

        col_l, col_r = st.columns(2)
        with col_l:
            yr_plot = yr_sua.dropna(subset=["value_t"]).sort_values("value_t", ascending=True).copy()
            yr_plot["color"] = yr_plot["value_t"].apply(lambda v: PALETTE["teal"] if v >= 0 else PALETTE["coral"])
            fig_bar = go.Figure(
                go.Bar(
                    x=yr_plot["value_t"] / 1e6,
                    y=yr_plot["metric_vi"],
                    orientation="h",
                    marker_color=yr_plot["color"],
                    name="Khối lượng (triệu tấn)",
                )
            )
            render_plotly_chart(
                fig_bar,
                f"{len(yr_plot)} cấu phần SUA Việt Nam năm {focus_y} (giữ nguyên dấu +/-)",
                "Cấu phần",
                "Triệu tấn",
                height=450,
                hovermode="y unified",
                show_legend=False,
                title_max_chars=40,
            )

        with col_r:
            all_metrics = sorted(sua["metric_vi"].dropna().unique().tolist())
            default_metrics = [
                m for m in ["Sản xuất", "Tiêu dùng lương thực", "Xuất khẩu", "Tồn kho đầu kỳ", "Biến động tồn kho", "Sai số thống kê"]
                if m in all_metrics
            ]
            chosen_m = st.multiselect("Chọn chỉ tiêu xem xu hướng", all_metrics, default=default_metrics, key="sua_metrics")
            trend_df = sua[sua["metric_vi"].isin(chosen_m)] if chosen_m else sua.iloc[0:0]
            if not trend_df.empty:
                fig_line = px.line(
                    trend_df,
                    x="year",
                    y=trend_df["value_t"] / 1e6,
                    color="metric_vi",
                    markers=True,
                    labels={"year": "Năm", "y": "Triệu tấn", "metric_vi": "Chỉ tiêu"},
                )
                render_plotly_chart(
                    fig_line,
                    "Diễn biến cấu phần SUA theo năm dương lịch",
                    "Triệu tấn",
                    "Năm",
                    height=460,
                    title_max_chars=40,
                )
            else:
                render_empty_notice("Chọn ít nhất một chỉ tiêu.")

        render_guardrail_note(
            "`NO_SUM_OVER_TIME` cho tồn kho đầu kỳ (`5113`). `SIGNED_FLOW`: giữ nguyên dấu âm/dương của `Biến động tồn kho (5071)` "
            "và `Sai số thống kê (5166)`, không lấy giá trị tuyệt đối."
        )
        render_dataframe(
            sua,
            column_order=["year", "element_code", "metric_vi", "value_t", "unit"],
            column_config={
                "year": st.column_config.NumberColumn("Năm", format="%d"),
                "element_code": st.column_config.TextColumn("Mã cấu phần"),
                "metric_vi": st.column_config.TextColumn("Cấu phần"),
                "value_t": st.column_config.NumberColumn("Giá trị (tấn)", format="%,.2f"),
                "unit": st.column_config.TextColumn("Đơn vị"),
            },
        )
        render_download_csv(sua, "sua_components_vn.csv", key="dl_sua")

with tab_psd:
    my_range = st.slider("Khoảng năm niên vụ (MY)", min_value=1960, max_value=2025, value=(2000, 2025), key="psd_years")
    psd = run_safe_query(cached_usda_psd, my_range[0], my_range[1])
    if psd is None:
        st.stop()
    if psd.empty:
        render_empty_notice()
    else:
        attr_vi_map = (
            psd[["attribute", "attribute_vi"]]
            .dropna(subset=["attribute"])
            .drop_duplicates("attribute")
            .set_index("attribute")["attribute_vi"]
            .to_dict()
        )
        piv = psd.pivot_table(index="market_year", columns="attribute", values="value", aggfunc="first").sort_index()
        if piv.empty:
            render_empty_notice("Không có dữ liệu PSD hợp lệ để tạo bảng cân đối.")
        else:
            latest_my = int(piv.index.max())

            def _psd_val(attr: str):
                return float(piv.loc[latest_my, attr]) if attr in piv.columns and pd.notna(piv.loc[latest_my, attr]) else None

            end_stk = _psd_val("Ending Stocks")
            dom_cons = _psd_val("Domestic Consumption")
            stu_latest = (end_stk / dom_cons * 100.0) if (end_stk is not None and dom_cons and dom_cons > 0) else None

            p1, p2, p3, p4 = st.columns(4)
            p1.metric(f"Sản xuất ({latest_my})", fmt_num((_psd_val("Production") or 0) / 1e6, 2, " triệu tấn") if _psd_val("Production") is not None else "—")
            p2.metric(f"Tiêu dùng nội địa ({latest_my})", fmt_num((dom_cons or 0) / 1e6, 2, " triệu tấn") if dom_cons is not None else "—")
            p3.metric(f"Tồn kho cuối kỳ ({latest_my})", fmt_num((end_stk or 0) / 1e6, 2, " triệu tấn") if end_stk is not None else "—")
            p4.metric(f"Tỷ lệ dự trữ ({latest_my})", fmt_num(stu_latest, 1, "%"))

            c1, c2 = st.columns(2)
            with c1:
                bal_cols = [c for c in ["Production", "Domestic Consumption", "Beginning Stocks", "Ending Stocks"] if c in piv.columns]
                fig_bal = go.Figure()
                color_map = {
                    "Production": PALETTE["teal"],
                    "Domestic Consumption": PALETTE["blue"],
                    "Beginning Stocks": PALETTE["slate"],
                    "Ending Stocks": PALETTE["gold"],
                }
                for col in bal_cols:
                    fig_bal.add_trace(
                        go.Scatter(
                            x=piv.index,
                            y=piv[col] / 1e6,
                            name=attr_vi_map.get(col, col),
                            mode="lines+markers",
                            line=dict(color=color_map.get(col, PALETTE["purple"]), width=2.2),
                        )
                    )
                render_plotly_chart(
                    fig_bal,
                    "Cân đối sản xuất, tiêu dùng & tồn kho theo niên vụ (MY)",
                    "Triệu tấn",
                    "Năm niên vụ (MY)",
                    height=450,
                    title_max_chars=40,
                )

            with c2:
                if "Ending Stocks" in piv.columns and "Domestic Consumption" in piv.columns:
                    stu_series = (piv["Ending Stocks"] / piv["Domestic Consumption"].where(piv["Domestic Consumption"] > 0)) * 100.0
                    fig_stu = go.Figure(
                        go.Scatter(
                            x=stu_series.index,
                            y=stu_series.values,
                            name="Tỷ lệ dự trữ (%)",
                            mode="lines+markers",
                            fill="tozeroy",
                            line=dict(color=PALETTE["gold"], width=2.2),
                        )
                    )
                    render_plotly_chart(
                        fig_stu,
                        "Tỷ lệ dự trữ cuối kỳ / tiêu dùng (%)",
                        "%",
                        "Năm niên vụ (MY)",
                        height=450,
                        show_legend=False,
                        title_max_chars=40,
                    )
                else:
                    render_empty_notice("Thiếu dữ liệu Tồn kho cuối kỳ hoặc Tiêu dùng nội địa.")

            trade_cols = [c for c in ["Exports", "TY Exports", "Imports", "TY Imports", "TY Imp. from U.S."] if c in piv.columns]
            if trade_cols:
                fig_tr = go.Figure()
                for col in trade_cols:
                    dash = "dash" if col.startswith("TY ") else "solid"
                    fig_tr.add_trace(
                        go.Scatter(
                            x=piv.index,
                            y=piv[col] / 1e6,
                            name=attr_vi_map.get(col, col),
                            mode="lines",
                            line=dict(width=2.2, dash=dash),
                        )
                    )
                render_plotly_chart(
                    fig_tr,
                    "So sánh thương mại Niên vụ (MY) và Năm thương mại (TY)",
                    "Triệu tấn",
                    "Năm niên vụ (MY)",
                    height=460,
                    legend_position="top",
                    extra_top_margin=16,
                    title_max_chars=60,
                )

        render_guardrail_note(
            "Không trộn năm niên vụ của USDA PSD với năm dương lịch của NSO/FAO. Không cộng tồn kho qua các niên vụ, "
            "không cộng Nhập khẩu từ Mỹ vào Tổng nhập khẩu năm TM, và không cộng Xuất khẩu (MY) với Xuất khẩu (TY)."
        )
        psd_disp = psd.copy()
        psd_disp["unit_vi"] = psd_disp["unit"].map(labels.localize_unit)
        render_dataframe(
            psd_disp,
            column_order=["market_year", "crop_year", "attribute_vi", "value", "unit_vi"],
            column_config={
                "market_year": st.column_config.NumberColumn("Năm niên vụ", format="%d"),
                "crop_year": st.column_config.TextColumn("Niên vụ"),
                "attribute_vi": st.column_config.TextColumn("Chỉ tiêu"),
                "value": st.column_config.NumberColumn("Giá trị", format="%,.2f"),
                "unit_vi": st.column_config.TextColumn("Đơn vị"),
            },
        )
        render_download_csv(psd, "usda_psd_vn.csv", key="dl_psd")
