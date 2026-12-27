"""Trang 5: Giá Gạo Quốc tế & Nội địa (`v_wb_benchmark`, `v_usda_price_reference`, `v_vn_quote`)."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from services import labels
from ui.cache import (
    cached_usda_price_reference,
    cached_vn_quote,
    cached_vn_quote_options,
    cached_wb_benchmark,
    run_safe_query,
)
from ui.components import (
    PALETTE,
    fmt_int,
    fmt_num,
    render_dataframe,
    render_download_csv,
    render_empty_notice,
    render_guardrail_note,
    render_plotly_chart,
)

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
        df_wb["unit_vi"] = df_wb["unit"].map(labels.localize_unit)
        series_opts = sorted(df_wb["series_name_vi"].dropna().unique().tolist())
        selected_series = st.multiselect("Chọn chuỗi hiển thị", series_opts, default=series_opts[:4], key="wb_series")
        wb_sub = df_wb[df_wb["series_name_vi"].isin(selected_series)] if selected_series else df_wb.iloc[0:0]

        if not wb_sub.empty:
            fig_price = go.Figure()
            for name, grp in wb_sub.groupby("series_name_vi"):
                unit_lbl = grp["unit_vi"].dropna().iloc[0] if grp["unit_vi"].notna().any() else ""
                fig_price.add_trace(
                    go.Scatter(
                        x=grp["month_date"],
                        y=grp["price_usd_t"],
                        name=f"{name} ({unit_lbl})" if unit_lbl else name,
                        mode="lines",
                        connectgaps=False,
                    )
                )
            render_plotly_chart(
                fig_price,
                "Diễn biến giá chuẩn quốc tế theo tháng",
                "Giá gốc theo đơn vị chuỗi",
                "Tháng",
                height=470,
                title_max_chars=58,
                xaxis_tickformat="%m/%Y",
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
                    "Biến động trượt 12 tháng (độ lệch chuẩn lợi suất log, %)",
                    "%",
                    "Tháng",
                    height=440,
                    title_max_chars=40,
                    xaxis_tickformat="%m/%Y",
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
                            height=440,
                            show_legend=False,
                            title_max_chars=40,
                            xaxis_tickformat="%m/%Y",
                        )
                    else:
                        render_empty_notice("Cần cả hai chuỗi gạo VN 5% và Thái 5% để tính chênh lệch.")
                else:
                    render_empty_notice("Chọn nhóm 'Gạo chuẩn quốc tế' hoặc 'Tất cả' để xem chênh lệch VN–Thái.")
        else:
            render_empty_notice("Hãy chọn ít nhất 1 chuỗi.")

        render_guardrail_note(
            "Không cộng gộp giá, không lấy trung bình chung giữa các đơn vị khác nhau (`USD/tấn` vs `USD/thùng`). "
            "Các đường vẽ đặt `connectgaps=False` để không che lấp tháng khuyết."
        )
        render_dataframe(
            df_wb,
            column_order=["month_date", "series_name_vi", "series_group", "price_usd_t", "unit_vi", "monthly_change_pct", "volatility_12m_pct"],
            column_config={
                "month_date": st.column_config.DateColumn("Tháng", format="MM/YYYY"),
                "series_name_vi": st.column_config.TextColumn("Chuỗi giá"),
                "series_group": st.column_config.TextColumn("Nhóm"),
                "price_usd_t": st.column_config.NumberColumn("Giá", format="%,.2f"),
                "unit_vi": st.column_config.TextColumn("Đơn vị"),
                "monthly_change_pct": st.column_config.NumberColumn("Biến động MoM (%)", format="%.2f%%"),
                "volatility_12m_pct": st.column_config.NumberColumn("Biến động 12T (%)", format="%.2f%%"),
            },
        )
        render_download_csv(df_wb.drop(columns=["unit_vi"]), "wb_benchmark.csv", key="dl_wb")

with tab_usda:
    u_years = st.slider("Khoảng năm tham chiếu", min_value=1985, max_value=2025, value=(2018, 2025), key="usda_years")
    df_usda = run_safe_query(cached_usda_price_reference, year_min=u_years[0], year_max=u_years[1])
    if df_usda is None:
        st.stop()
    if df_usda.empty:
        render_empty_notice()
    else:
        u1, u2 = st.columns(2)
        mode_map = {
            "Kỳ tháng (không trộn bình quân niên vụ)": "monthly",
            "Chỉ bình quân niên vụ (MARKETING)": "marketing",
            "Tất cả (xếp theo thời gian)": "all",
        }
        monthly_mode = u1.radio(
            "Loại kỳ tham chiếu",
            list(mode_map.keys()),
            horizontal=False,
        )
        mode_key = mode_map[monthly_mode]
        sub_u, ordered_labels = labels.prepare_usda_price_frame(df_usda, mode_key)

        loc_opts = sorted(sub_u["location_vi"].dropna().unique().tolist()) if not sub_u.empty else []
        sel_loc = u2.multiselect("Quốc gia xuất khẩu", loc_opts, default=loc_opts, key="usda_loc")
        sub_u = sub_u[sub_u["location_vi"].isin(sel_loc)].copy() if sel_loc else sub_u.iloc[0:0]

        if not sub_u.empty:
            sub_u["series_name"] = sub_u["location_vi"] + " · " + sub_u["commodity_class_vi"]
            sub_u["unit_vi"] = sub_u["unit"].map(labels.localize_unit)
            sub_u = sub_u.sort_values(["sort_key", "series_name"])
            fig_u = go.Figure()
            for sname, grp in sub_u.groupby("series_name", sort=True):
                grp_sorted = grp.sort_values("sort_key")
                fig_u.add_trace(
                    go.Scatter(
                        x=grp_sorted["time_axis"],
                        y=grp_sorted["price_usd_t"],
                        name=sname,
                        mode="lines+markers" if mode_key == "marketing" else "lines",
                        connectgaps=False,
                    )
                )
            if mode_key == "monthly":
                fig_u.add_vrect(
                    x0="2023-08-01",
                    x1="2024-08-31",
                    fillcolor="rgba(220,38,38,0.08)",
                    line_width=0,
                    annotation_text="Ấn Độ cấm XK gạo trắng (08/2023–08/2024)",
                    annotation_position="inside top left",
                    annotation_font_size=11,
                )
            elif mode_key == "all" and ordered_labels:
                fig_u.update_xaxes(categoryorder="array", categoryarray=ordered_labels)

            render_plotly_chart(
                fig_u,
                "Giá gạo xuất khẩu FOB tham chiếu (USDA Yearbook)",
                "USD/tấn",
                "Kỳ tham chiếu",
                height=520,
                legend_position="right",
                right_margin=16,
                title_max_chars=58,
                xaxis_tickformat="%m/%Y" if mode_key == "monthly" else None,
            )
        else:
            render_empty_notice("Không có dữ liệu phù hợp với kỳ tham chiếu / quốc gia đang chọn.")

        render_guardrail_note(
            "Khoảng trống thể hiện thiếu báo giá hoặc lệnh cấm xuất khẩu — không nội suy che lấp (ví dụ 13 tháng khuyết của gạo Ấn Độ 5% tấm giai đoạn 08/2023–08/2024)."
        )
        usda_table = sub_u.copy()
        if "unit_vi" not in usda_table.columns and not usda_table.empty:
            usda_table["unit_vi"] = usda_table["unit"].map(labels.localize_unit)
        render_dataframe(
            usda_table,
            column_order=["reference_year", "period_label", "location_vi", "commodity_class_vi", "price_usd_t", "unit_vi"],
            column_config={
                "reference_year": st.column_config.NumberColumn("Năm", format="%d"),
                "period_label": st.column_config.TextColumn("Kỳ tham chiếu"),
                "location_vi": st.column_config.TextColumn("Quốc gia"),
                "commodity_class_vi": st.column_config.TextColumn("Chủng loại gạo"),
                "price_usd_t": st.column_config.NumberColumn("Giá (USD/tấn)", format="%,.2f"),
                "unit_vi": st.column_config.TextColumn("Đơn vị"),
            },
        )
        render_download_csv(
            usda_table.drop(columns=["period_num", "sort_key", "time_axis", "series_name", "unit_vi"], errors="ignore"),
            "usda_price_reference.csv",
            key="dl_usda_price",
        )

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

    canonical_markets = opts["markets"]
    market_variants = opts.get("market_variants", {})
    market_commodities = opts.get("market_commodities", {})

    default_mkts = ["An Giang"] if "An Giang" in canonical_markets else canonical_markets[:1]
    sel_mkts = v2.multiselect("Thị trường / Tỉnh", canonical_markets, default=default_mkts, key="vn_mkt")

    # Ưu tiên mặc định 3 giống thực sự xuất hiện nhiều nhất tại thị trường đang chọn
    # (tránh chọn mặc định '108', '15% tấm' không tồn tại ở An Giang gây màn hình trống).
    ranked_cmds_for_mkts: list[str] = []
    for m in sel_mkts:
        for cmd in market_commodities.get(m, []):
            if cmd not in ranked_cmds_for_mkts:
                ranked_cmds_for_mkts.append(cmd)
    default_cmds = ranked_cmds_for_mkts[:3] if ranked_cmds_for_mkts else opts["commodities"][:3]
    sel_cmds = v3.multiselect("Giống lúa / Gạo", opts["commodities"], default=default_cmds, key="vn_cmd")
    sel_types = v4.multiselect("Loại giá", opts["price_types"], default=[], key="vn_type")
    exclude_outliers = st.checkbox(
        "Loại bản ghi báo giá bất thường từ nguồn gốc (< 2,000 đ/kg: giá 0 hoặc lỗi đơn vị nghìn đ/kg)",
        value=True,
        key="vn_exclude_outliers",
    )

    expanded_markets: list[str] = []
    for m in sel_mkts:
        for raw_var in market_variants.get(m, [m]):
            if raw_var not in expanded_markets:
                expanded_markets.append(raw_var)

    df_vn = run_safe_query(
        cached_vn_quote,
        year_min=vn_years[0],
        year_max=vn_years[1],
        markets=tuple(expanded_markets),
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
        clean_vn, outlier_count = labels.filter_valid_vn_quotes(df_vn)
        display_vn = clean_vn if exclude_outliers else df_vn.copy()

        if outlier_count > 0:
            if exclude_outliers:
                st.info(
                    f"Đã tự động loại {fmt_int(outlier_count)} bản ghi báo giá bất thường từ nguồn gốc "
                    "(< 2,000 đ/kg — gồm giá 0 đ/kg hoặc lỗi nhập theo nghìn đ/kg như 7.3–26.5 đ/kg ở Đồng Tháp/Thái Bình năm 2024). "
                    "Bỏ chọn ô phía trên nếu cần đối chiếu dữ liệu thô."
                )
            else:
                st.warning(
                    f"Đang bao gồm {fmt_int(outlier_count)} bản ghi bất thường (< 2,000 đ/kg) "
                    "từ dữ liệu thô trong KPI và biểu đồ."
                )

        if display_vn.empty:
            render_empty_notice(
                "Toàn bộ báo giá khớp bộ lọc hiện tại đều nằm trong nhóm bất thường (< 2,000 đ/kg). "
                "Bỏ chọn ô lọc phía trên nếu muốn xem dữ liệu thô."
            )
        else:
            num_vn = display_vn.dropna(subset=["price_vnd_kg"])
            min_price = float(num_vn["price_vnd_kg"].min()) if not num_vn.empty else None
            min_decimals = 2 if min_price is not None and 0 < min_price < 100 else 0

            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Số bản ghi báo giá", fmt_int(len(display_vn)))
            m2.metric("Giá thấp nhất", fmt_num(min_price, min_decimals, " đ/kg"))
            m3.metric("Giá cao nhất", fmt_num(num_vn["price_vnd_kg"].max() if not num_vn.empty else None, 0, " đ/kg"))
            m4.metric(
                "Khoảng cách TB giữa kỳ báo giá",
                fmt_num(display_vn["days_since_previous_quote"].dropna().mean(), 1, " ngày"),
            )

            display_vn["full_series"] = (
                display_vn["market"]
                + " · "
                + display_vn["series_label"]
                + " ("
                + display_vn["information_source"].fillna("")
                + ")"
            )
            top_series = display_vn["full_series"].value_counts().head(8).index.tolist()
            plot_vn = display_vn[display_vn["full_series"].isin(top_series)].sort_values("date")
            fig_vn = px.line(
                plot_vn,
                x="date",
                y="price_vnd_kg",
                color="full_series",
                labels={"date": "Ngày", "price_vnd_kg": "đ/kg", "full_series": "Chuỗi báo giá"},
            )
            fig_vn.update_traces(connectgaps=False)
            render_plotly_chart(
                fig_vn,
                "Diễn biến báo giá lúa gạo nội địa VN (tối đa 8 chuỗi nhiều bản ghi nhất)",
                "đ/kg",
                "Ngày",
                height=540,
                legend_y=-0.36,
                bottom_margin=160,
                title_max_chars=58,
                xaxis_tickformat="%m/%Y",
            )

            render_guardrail_note(
                "Không gộp các nguồn tin hoặc loại giá khác nhau thành một chuỗi. "
                "Không nội suy vào ngày nghỉ/không có báo giá; đã gom biến thể viết hoa `Hậu GIang` về `Hậu Giang`."
            )
            vn_clean = display_vn.drop(columns=["full_series"])
            render_dataframe(
                vn_clean,
                column_order=["date", "market", "commodity", "price_type", "price_vnd_kg", "information_source", "days_since_previous_quote"],
                column_config={
                    "date": st.column_config.DateColumn("Ngày", format="DD/MM/YYYY"),
                    "market": st.column_config.TextColumn("Thị trường / Tỉnh"),
                    "commodity": st.column_config.TextColumn("Giống lúa / Gạo"),
                    "price_type": st.column_config.TextColumn("Loại giá"),
                    "price_vnd_kg": st.column_config.NumberColumn("Giá (đ/kg)", format="%,.0f"),
                    "information_source": st.column_config.TextColumn("Nguồn tin"),
                    "days_since_previous_quote": st.column_config.NumberColumn("Cách kỳ trước (ngày)", format="%d"),
                },
            )
            render_download_csv(vn_clean, "vn_market_quotes.csv", key="dl_vn")
