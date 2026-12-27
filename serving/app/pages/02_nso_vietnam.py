"""Trang 2: Sản xuất Lúa Việt Nam (NSO) — Quốc gia, Mùa vụ, 63 Tỉnh & 6 Vùng."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ui.cache import (
    cached_nso_annual,
    cached_nso_provincial,
    cached_nso_provincial_options,
    cached_nso_seasonal,
    cached_nso_yield,
    run_safe_query,
)
from ui.components import (
    PALETTE,
    fmt_num,
    render_dataframe,
    render_download_csv,
    render_empty_notice,
    render_guardrail_note,
    render_plotly_chart,
)

st.title("Sản xuất Lúa Việt Nam (NSO)")
st.caption("Nguồn: Cục Thống kê Việt Nam (chỉ tiêu sản lượng, diện tích, năng suất công bố cấp quốc gia, tỉnh và vùng).")

tab_nat, tab_prov = st.tabs(["Quốc gia & Mùa vụ (1990–2024)", "63 Tỉnh/TP & 6 Vùng kinh tế"])

with tab_nat:
    year_range = st.slider("Khoảng năm", min_value=1990, max_value=2024, value=(1990, 2024), key="nso_nat_years")
    df_ann = run_safe_query(cached_nso_annual, year_range[0], year_range[1])
    df_sea = run_safe_query(cached_nso_seasonal, year_range[0], year_range[1])
    df_yld = run_safe_query(cached_nso_yield, year_range[0], year_range[1])

    if df_ann is None:
        st.stop()
    if df_ann.empty:
        render_empty_notice()
    else:
        df_ann = df_ann.sort_values("year").copy()
        df_ann["prod_yoy_pct"] = df_ann["production_t"].pct_change() * 100.0
        latest = df_ann.iloc[-1]
        peak_row = df_ann.loc[df_ann["production_t"].idxmax()] if df_ann["production_t"].notna().any() else None

        k1, k2, k3, k4 = st.columns(4)
        k1.metric(
            f"Sản lượng ({int(latest['year'])})",
            fmt_num(latest["production_t"] / 1e6, 2, " triệu tấn") if pd.notna(latest["production_t"]) else "—",
            fmt_num(latest["prod_yoy_pct"], 2, "% YoY") if pd.notna(latest["prod_yoy_pct"]) else None,
        )
        k2.metric(
            f"Diện tích gieo trồng ({int(latest['year'])})",
            fmt_num(latest["area_ha"] / 1e6, 2, " triệu ha") if pd.notna(latest["area_ha"]) else "—",
        )
        if df_yld is not None and not df_yld.empty:
            valid_yld = df_yld.dropna(subset=["yield_kg_ha"]).sort_values("year")
            if not valid_yld.empty:
                ly = valid_yld.iloc[-1]
                k3.metric(f"Năng suất công bố ({int(ly['year'])})", fmt_num(ly["yield_kg_ha"], 0, " kg/ha"))
            else:
                k3.metric("Năng suất công bố", "—")
        else:
            k3.metric("Năng suất công bố", "—")
        if peak_row is not None:
            k4.metric(
                f"Đỉnh sản lượng ({int(peak_row['year'])})",
                fmt_num(peak_row["production_t"] / 1e6, 2, " triệu tấn"),
            )
        else:
            k4.metric("Đỉnh sản lượng", "—")

        col_l, col_r = st.columns(2)
        with col_l:
            fig_main = go.Figure()
            fig_main.add_trace(
                go.Bar(
                    x=df_ann["year"],
                    y=df_ann["production_t"] / 1e6,
                    name="Sản lượng (triệu tấn)",
                    marker_color=PALETTE["teal"],
                )
            )
            fig_main.add_trace(
                go.Scatter(
                    x=df_ann["year"],
                    y=df_ann["area_ha"] / 1e6,
                    name="Diện tích (triệu ha)",
                    mode="lines+markers",
                    yaxis="y2",
                    line=dict(color=PALETTE["gold"], width=2.5),
                )
            )
            fig_main.update_layout(
                yaxis2=dict(
                    title="Triệu ha",
                    overlaying="y",
                    side="right",
                    showgrid=False,
                    automargin=True,
                    nticks=5,
                    tickformat=",.1f",
                ),
            )
            render_plotly_chart(
                fig_main,
                "Sản lượng & Diện tích gieo trồng cả năm",
                "Triệu tấn",
                "Năm",
                height=440,
                title_max_chars=40,
                right_margin=60,
            )

        with col_r:
            if df_yld is not None and not df_yld.empty:
                fig_yld = go.Figure()
                fig_yld.add_trace(
                    go.Scatter(
                        x=df_yld["year"],
                        y=df_yld["yield_kg_ha"],
                        name="Năng suất (kg/ha)",
                        mode="lines+markers",
                        line=dict(color=PALETTE["blue"], width=2.5),
                    )
                )
                render_plotly_chart(
                    fig_yld,
                    "Năng suất lúa công bố cả năm (V06.14)",
                    "kg/ha",
                    "Năm",
                    height=440,
                    show_legend=False,
                    title_max_chars=40,
                )
            else:
                render_empty_notice("Không có dữ liệu năng suất công bố trong khoảng năm đã chọn.")

        col_yoy, col_sea = st.columns(2)
        with col_yoy:
            yoy_df = df_ann.dropna(subset=["prod_yoy_pct"]).copy()
            yoy_df["color"] = yoy_df["prod_yoy_pct"].apply(
                lambda v: PALETTE["teal"] if v >= 0 else PALETTE["coral"]
            )
            fig_yoy = go.Figure(
                go.Bar(
                    x=yoy_df["year"],
                    y=yoy_df["prod_yoy_pct"],
                    marker_color=yoy_df["color"],
                    name="Tăng trưởng YoY (%)",
                )
            )
            render_plotly_chart(
                fig_yoy,
                "Tăng trưởng sản lượng YoY (%)",
                "%",
                "Năm",
                height=410,
                show_legend=False,
                title_max_chars=40,
            )

        with col_sea:
            if df_sea is not None and not df_sea.empty:
                fig_sea = px.area(
                    df_sea,
                    x="year",
                    y=df_sea["production_t"] / 1e6,
                    color="season_label_vi",
                    labels={"x": "Năm", "y": "Triệu tấn", "season_label_vi": "Mùa vụ"},
                )
                render_plotly_chart(
                    fig_sea,
                    "Cơ cấu sản lượng theo mùa vụ (tách riêng với cả năm)",
                    "Triệu tấn",
                    "Năm",
                    height=440,
                    title_max_chars=40,
                )
            else:
                render_empty_notice("Không có dữ liệu mùa vụ.")

        render_guardrail_note(
            "Không cộng dòng cả năm chung với các mùa vụ rời nhau; năng suất công bố lấy trực tiếp từ V06.14 (không tính trung bình cộng qua tỉnh)."
        )
        with st.expander("Bảng số liệu quốc gia & tải CSV"):
            render_dataframe(
                df_ann,
                column_order=["year", "production_t", "area_ha", "prod_yoy_pct", "publication"],
                column_config={
                    "year": st.column_config.NumberColumn("Năm", format="%d"),
                    "production_t": st.column_config.NumberColumn("Sản lượng (tấn)", format="%,.0f"),
                    "area_ha": st.column_config.NumberColumn("Diện tích (ha)", format="%,.0f"),
                    "prod_yoy_pct": st.column_config.NumberColumn("Tăng trưởng YoY (%)", format="%.2f%%"),
                    "publication": st.column_config.TextColumn("Biểu nguồn"),
                },
            )
            render_download_csv(df_ann, "nso_national_annual.csv", key="dl_nso_ann")
            if df_sea is not None and not df_sea.empty:
                render_download_csv(df_sea, "nso_national_seasonal.csv", "Tải CSV mùa vụ", key="dl_nso_sea")

with tab_prov:
    prov_opts = run_safe_query(cached_nso_provincial_options)
    if prov_opts is None:
        st.stop()
    p_col1, p_col2, p_col3 = st.columns(3)
    geo_label = p_col1.radio(
        "Cấp địa lý (không trộn lẫn)",
        options=["Tỉnh/TP", "Vùng kinh tế"],
        horizontal=True,
    )
    geo_level = "province" if geo_label == "Tỉnh/TP" else "region"
    season_pairs = prov_opts["seasons_by_geo"].get(geo_level) or [
        ("annual", "Cả năm"),
        ("winter_spring", "Đông xuân"),
        ("summer_autumn_autumn_winter", "Hè thu và Thu đông"),
        ("main_season", "Vụ mùa"),
    ]
    season_map = {label: code for code, label in season_pairs}
    season_choice = p_col2.selectbox("Mùa vụ", list(season_map.keys()))
    season_code = season_map[season_choice]
    min_y = int(prov_opts["min_year"])
    max_y = int(prov_opts["max_year"])
    selected_year = p_col3.number_input("Năm xem xếp hạng", min_value=min_y, max_value=max_y, value=max_y, step=1)

    df_prov = run_safe_query(
        cached_nso_provincial,
        year_min=int(selected_year),
        year_max=int(selected_year),
        geo_level=geo_level,
        season=season_code,
    )
    if df_prov is None:
        st.stop()
    if df_prov.empty:
        render_empty_notice(f"Không có số liệu {geo_label} cho mùa {season_choice} năm {int(selected_year)}.")
    else:
        metric_map = {
            "Sản lượng (tấn)": "production_t",
            "Diện tích (ha)": "area_ha",
            "Năng suất (kg/ha)": "yield_kg_ha",
        }
        chosen_metric_label = st.selectbox("Chỉ tiêu xếp hạng", list(metric_map.keys()))
        metric_col = metric_map[chosen_metric_label]

        ranked = df_prov.dropna(subset=[metric_col]).sort_values(metric_col, ascending=False).copy()
        if ranked.empty:
            render_empty_notice(f"Chỉ tiêu {chosen_metric_label} đang trống ở năm/vụ đã chọn.")
        else:
            top_n = 15 if geo_level == "province" else len(ranked)
            top_df = ranked.head(top_n).sort_values(metric_col, ascending=True)
            fig_top = px.bar(
                top_df,
                x=metric_col,
                y="province_name_vi",
                orientation="h",
                labels={metric_col: chosen_metric_label, "province_name_vi": geo_label},
                color_discrete_sequence=[PALETTE["teal"]],
            )
            render_plotly_chart(
                fig_top,
                f"Top {min(top_n, len(ranked))} {geo_label} — {chosen_metric_label} ({int(selected_year)}, {season_choice})",
                geo_label,
                chosen_metric_label,
                height=max(400, min(640, 28 * len(top_df) + 110)),
                hovermode="y unified",
                show_legend=False,
                title_max_chars=60,
            )

            render_guardrail_note(
                "Tách biệt hoàn toàn cấp Tỉnh/TP và cấp Vùng kinh tế; giữ nguyên ranh giới lịch sử từ nguồn NSO (không tự gộp nhãn địa lý). "
                "Lưu ý: các biểu cấp tỉnh/vùng (`V06.13`–`V06.24`) chỉ công bố vụ gộp `Hè thu và Thu đông` (32 tỉnh / 4 vùng phía Nam & miền Trung), "
                "không tách riêng `Hè thu` như biểu quốc gia `V06.12`."
            )
            prov_cols = ["year", "province_name_vi", "geo_level_vi", "season_label_vi", "production_t", "area_ha", "yield_kg_ha"]
            render_dataframe(
                ranked[prov_cols],
                column_config={
                    "year": st.column_config.NumberColumn("Năm", format="%d"),
                    "province_name_vi": st.column_config.TextColumn(geo_label),
                    "geo_level_vi": st.column_config.TextColumn("Cấp địa lý"),
                    "season_label_vi": st.column_config.TextColumn("Mùa vụ"),
                    "production_t": st.column_config.NumberColumn("Sản lượng (tấn)", format="%,.0f"),
                    "area_ha": st.column_config.NumberColumn("Diện tích (ha)", format="%,.0f"),
                    "yield_kg_ha": st.column_config.NumberColumn("Năng suất (kg/ha)", format="%,.0f"),
                },
            )
            render_download_csv(
                ranked[prov_cols],
                f"nso_{geo_level}_{season_code}_{int(selected_year)}.csv",
                key="dl_nso_prov",
            )
