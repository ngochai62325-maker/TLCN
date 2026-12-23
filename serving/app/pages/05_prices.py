"""Trang 5: Giá Gạo Quốc tế & Nội địa (`v_wb_benchmark`, `v_usda_price_reference`, `v_vn_quote`)."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ui.cache import (
    cached_usda_price_reference,
    cached_vn_quote,
    cached_vn_quote_options,
    cached_wb_benchmark,
    run_safe_query,
)
from ui.components import PALETTE, fmt_num, render_download_csv, render_empty_notice, render_guardrail_note, render_plotly_chart

st.title("Giá Gạo Quốc tế & Nội địa Việt Nam")
st.caption("Nguồn: World Bank Pink Sheet, USDA Rice Yearbook FOB và Thị trường Nông sản VN.")

tab_wb, tab_usda, tab_vn = st.tabs([
    "World Bank (Giá tháng 2000–2025)",
    "USDA FOB Tham chiếu (4 nước)",
    "Giá Nội địa VN (Hàng ngày)",
])

with tab_wb:
    w1, w2 = st.columns([2, 1])
    wb_years = w1.slider("Khoảng năm", min_value=2000, max_value=2025, value=(2010, 2025), key="wb_years")
    wb_group = w2.selectbox(
        "Nhóm chuỗi (tách đơn vị)",
        options=["Gạo chuẩn quốc tế", "Vật tư & Năng lượng", "Tất cả"],
    )
    df_wb = run_safe_query(
        cached_wb_benchmark,
        year_min=wb_years[0],
        year_max=wb_years[1],
        series_group=None if wb_group == "Tất cả" else wb_group,
    )
    if df_wb is None:
        st.stop()
    if df_wb.empty:
        render_empty_notice()
    else:
        df_wb = df_wb.copy()
        df_wb["month_date"] = pd.to_datetime(df_wb["month_date"])
        series_opts = sorted(df_wb["series_name_vi"].dropna().unique().tolist())
        selected_series = st.multiselect("Chọn chuỗi hiển thị", series_opts, default=series_opts[:4], key="wb_series")
        wb_sub = df_wb[df_wb["series_name_vi"].isin(selected_series)] if selected_series else df_wb.iloc[0:0]

        if not wb_sub.empty:
            fig_price = go.Figure()
            for name, grp in wb_sub.groupby("series_name_vi"):
                unit = grp["unit"].dropna().iloc[0] if grp["unit"].notna().any() else ""
                fig_price.add_trace(
                    go.Scatter(
                        x=grp["month_date"],
                        y=grp["price_usd_t"],
                        name=f"{name} ({unit})",
                        mode="lines",
                        connectgaps=False,
                    )
                )
            render_plotly_chart(
                fig_price,
                "Diễn biến giá chuẩn quốc tế theo tháng",
                "Giá gốc theo đơn vị chuỗi",
                "Tháng",
                height=450,
                title_max_chars=74,
            )

            col_vol, col_spr = st.columns(2)
            with col_vol:
                fig_vol = go.Figure()
                for name, grp in wb_sub.groupby("series_name_vi"):
                    fig_vol.add_trace(
                        go.Scatter(
                            x=grp["month_date"],
                            y=grp["volatility_12m_pct"],
                            name=name,
                            mode="lines",
                            connectgaps=False,
                        )
                    )
                render_plotly_chart(
                    fig_vol,
                    "Biến động trượt 12 tháng (StdDev log-return, %)",
                    "%",
                    "Tháng",
                    height=410,
                    title_max_chars=46,
                )

            with col_spr:
                rice_only = df_wb[df_wb["series_code"].isin(["rice_viet_namese_5", "rice_thai_5"])]
                if not rice_only.empty:
                    piv_r = rice_only.pivot_table(index="month_date", columns="series_code", values="price_usd_t", aggfunc="first")
                    if {"rice_viet_namese_5", "rice_thai_5"}.issubset(piv_r.columns):
                        spread = (piv_r["rice_viet_namese_5"] - piv_r["rice_thai_5"]).dropna()
                        colors = [PALETTE["teal"] if v >= 0 else PALETTE["coral"] for v in spread.values]
                        fig_spr = go.Figure(go.Bar(x=spread.index, y=spread.values, marker_color=colors, name="VN 5% − Thái 5%"))
                        render_plotly_chart(
                            fig_spr,
                            "Chênh lệch giá gạo VN 5% − Thái 5% (USD/tấn)",
                            "USD/tấn",
                            "Tháng",
                            height=410,
                            show_legend=False,
                            title_max_chars=46,
                        )
                    else:
                        render_empty_notice("Cần cả hai chuỗi gạo VN 5% và Thái 5% để tính chênh lệch.")
                else:
                    render_empty_notice("Chọn nhóm 'Gạo chuẩn quốc tế' hoặc 'Tất cả' để xem chênh lệch VN–Thái.")
        else:
            render_empty_notice("Hãy chọn ít nhất 1 chuỗi.")

        render_guardrail_note(
            "Không cộng gộp giá (`NEVER_SUM`), không lấy trung bình chung giữa các đơn vị khác nhau (`USD/tonne` vs `USD/bbl`). "
            "Các đường vẽ đặt `connectgaps=False` để không che lấp tháng khuyết."
        )
        st.dataframe(df_wb, use_container_width=True, hide_index=True)
        render_download_csv(df_wb, "wb_benchmark.csv", key="dl_wb")

with tab_usda:
    u_years = st.slider("Khoảng năm tham chiếu", min_value=1985, max_value=2025, value=(2018, 2025), key="usda_years")
    df_usda = run_safe_query(cached_usda_price_reference, year_min=u_years[0], year_max=u_years[1])
    if df_usda is None:
        st.stop()
    if df_usda.empty:
        render_empty_notice()
    else:
        u1, u2 = st.columns(2)
        periods_all = sorted(df_usda["reference_period"].dropna().unique().tolist())
        monthly_mode = u1.radio(
            "Loại kỳ tham chiếu",
            ["Kỳ tháng (không trộn MARKETING/YEAR)", "Chỉ MARKETING/YEAR", "Tất cả"],
            horizontal=False,
        )
        month_order = {
            "JANUARY": 1, "FEBRUARY": 2, "MARCH": 3, "APRIL": 4, "MAY": 5, "JUNE": 6,
            "JULY": 7, "AUGUST": 8, "SEPTEMBER": 9, "OCTOBER": 10, "NOVEMBER": 11, "DECEMBER": 12,
        }
        if monthly_mode.startswith("Kỳ tháng"):
            sub_u = df_usda[df_usda["reference_period"].isin(month_order.keys())].copy()
            sub_u["period_num"] = sub_u["reference_period"].map(month_order)
            sub_u["time_axis"] = pd.to_datetime(
                sub_u["reference_year"].astype(str) + "-" + sub_u["period_num"].astype(str).str.zfill(2) + "-01"
            )
        elif monthly_mode.startswith("Chỉ"):
            sub_u = df_usda[~df_usda["reference_period"].isin(month_order.keys())].copy()
            sub_u["time_axis"] = sub_u["reference_year"]
        else:
            sub_u = df_usda.copy()
            sub_u["time_axis"] = sub_u["reference_year"].astype(str) + " " + sub_u["reference_period"].astype(str)

        loc_opts = sorted(sub_u["location_vi"].dropna().unique().tolist())
        sel_loc = u2.multiselect("Quốc gia xuất khẩu", loc_opts, default=loc_opts, key="usda_loc")
        sub_u = sub_u[sub_u["location_vi"].isin(sel_loc)].copy() if sel_loc else sub_u.iloc[0:0]

        if not sub_u.empty:
            sub_u["series_name"] = sub_u["location_vi"] + " · " + sub_u["commodity_class_vi"]
            sub_u = sub_u.sort_values(["series_name", "time_axis"])
            fig_u = go.Figure()
            for sname, grp in sub_u.groupby("series_name"):
                fig_u.add_trace(
                    go.Scatter(
                        x=grp["time_axis"],
                        y=grp["price_usd_t"],
                        name=sname,
                        mode="lines",
                        connectgaps=False,
                    )
                )
            if monthly_mode.startswith("Kỳ tháng"):
                fig_u.add_vrect(
                    x0="2023-08-01", x1="2024-08-31",
                    fillcolor="rgba(220,38,38,0.08)", line_width=0,
                    annotation_text="Ấn Độ cấm XK gạo trắng (08/2023–08/2024)",
                    annotation_position="inside top left",
                    annotation_font_size=11,
                )
            render_plotly_chart(
                fig_u,
                "Giá gạo xuất khẩu FOB tham chiếu (USDA Yearbook) — khoảng trống thể hiện thiếu báo giá/lệnh cấm",
                "USD/tấn",
                "Kỳ tham chiếu",
                height=470,
                title_max_chars=74,
            )
        else:
            render_empty_notice()

        render_guardrail_note(
            "Không nội suy che lấp giá trị khuyết: khoảng trống 13 tháng của `INDIA 5% BROKEN` (08/2023–08/2024) là tín hiệu chính sách."
        )
        st.dataframe(sub_u.drop(columns=["period_num", "time_axis"], errors="ignore"), use_container_width=True, hide_index=True)
        render_download_csv(sub_u.drop(columns=["period_num", "time_axis"], errors="ignore"), "usda_price_reference.csv", key="dl_usda_price")

with tab_vn:
    opts = run_safe_query(cached_vn_quote_options)
    if opts is None:
        st.stop()
    v1, v2, v3, v4 = st.columns(4)
    min_y = int(opts["min_year"])
    max_y = int(opts["max_year"])
    if min_y < max_y:
        vn_years = v1.slider(
            "Khoảng năm",
            min_value=min_y,
            max_value=max_y,
            value=(max(min_y, max_y - 2), max_y),
            key="vn_years",
        )
    else:
        v1.caption(f"Năm dữ liệu: **{min_y}**")
        vn_years = (min_y, max_y)
    default_mkts = ["An Giang"] if "An Giang" in opts["markets"] else opts["markets"][:1]
    sel_mkts = v2.multiselect("Thị trường / Tỉnh", opts["markets"], default=default_mkts, key="vn_mkt")
    default_cmds = opts["commodities"][:3]
    sel_cmds = v3.multiselect("Giống lúa / Gạo", opts["commodities"], default=default_cmds, key="vn_cmd")
    sel_types = v4.multiselect("Loại giá", opts["price_types"], default=[], key="vn_type")

    df_vn = run_safe_query(
        cached_vn_quote,
        year_min=vn_years[0],
        year_max=vn_years[1],
        markets=tuple(sel_mkts),
        commodities=tuple(sel_cmds),
        price_types=tuple(sel_types),
    )
    if df_vn is None:
        st.stop()
    if df_vn.empty:
        render_empty_notice("Không có báo giá khớp bộ lọc hiện tại.")
    else:
        df_vn = df_vn.copy()
        df_vn["date"] = pd.to_datetime(df_vn["date"])
        num_vn = df_vn.dropna(subset=["price_vnd_kg"])

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Số bản ghi báo giá", f"{len(df_vn):,}".replace(",", "."))
        m2.metric("Giá thấp nhất", fmt_num(num_vn["price_vnd_kg"].min() if not num_vn.empty else None, 0, " đ/kg"))
        m3.metric("Giá cao nhất", fmt_num(num_vn["price_vnd_kg"].max() if not num_vn.empty else None, 0, " đ/kg"))
        m4.metric(
            "Khoảng cách TB giữa kỳ báo giá",
            fmt_num(df_vn["days_since_previous_quote"].dropna().mean(), 1, " ngày"),
        )

        df_vn["full_series"] = df_vn["market"] + " · " + df_vn["series_label"] + " (" + df_vn["information_source"].fillna("") + ")"
        top_series = df_vn["full_series"].value_counts().head(8).index.tolist()
        plot_vn = df_vn[df_vn["full_series"].isin(top_series)].sort_values("date")
        fig_vn = px.line(
            plot_vn,
            x="date",
            y="price_vnd_kg",
            color="full_series",
            labels={"date": "Ngày", "price_vnd_kg": "VND/kg", "full_series": "Chuỗi báo giá"},
        )
        fig_vn.update_traces(connectgaps=False)
        render_plotly_chart(
            fig_vn,
            "Diễn biến báo giá lúa gạo nội địa VN (tối đa 8 chuỗi nhiều bản ghi nhất)",
            "VND/kg",
            "Ngày",
            height=490,
            legend_y=-0.24,
            title_max_chars=74,
        )

        render_guardrail_note(
            "Không gộp các nguồn tin (`information_source`) hoặc loại giá (`price_type`) khác nhau thành một chuỗi. "
            "Không nội suy vào ngày nghỉ/không có báo giá."
        )
        st.dataframe(df_vn.drop(columns=["full_series"]), use_container_width=True, hide_index=True)
        render_download_csv(df_vn.drop(columns=["full_series"]), "vn_market_quotes.csv", key="dl_vn")
