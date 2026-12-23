"""Trang 3: Sản xuất & Năng suất Lúa Toàn cầu (FAOSTAT `v_fao_production`)."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from ui.cache import cached_fao_production, run_safe_query
from ui.components import PALETTE, fmt_num, render_download_csv, render_empty_notice, render_guardrail_note, render_plotly_chart

st.title("Sản xuất & Năng suất Lúa Toàn cầu (FAOSTAT)")
st.caption("Nguồn: `iceberg.bi_serving.v_fao_production` (lúa `CPC 0113`, 1961–2024).")

f1, f2, f3 = st.columns([2, 1, 1])
year_range = f1.slider("Khoảng năm", min_value=1961, max_value=2024, value=(1990, 2024), key="fao_years")
scope_mode = f2.radio("Phạm vi quốc gia", ["Core Asia 5", "Tất cả quốc gia"], horizontal=True)
focus_year = f3.number_input("Năm xếp hạng", min_value=1961, max_value=2024, value=2023, step=1)

df = run_safe_query(
    cached_fao_production,
    year_min=year_range[0],
    year_max=year_range[1],
    core_only=(scope_mode == "Core Asia 5"),
    country_only=True,
)
if df is None:
    st.stop()
if df.empty:
    render_empty_notice()
    st.stop()

yr_df = df[df["year"] == int(focus_year)].copy()
paired_yr = yr_df[yr_df["paired_valid"] == True]  # noqa: E712
tot_prod = paired_yr["paired_production_t"].sum() if not paired_yr.empty else 0.0
tot_area = paired_yr["paired_area_ha"].sum() if not paired_yr.empty else 0.0
weighted_yield = (1000.0 * tot_prod / tot_area) if tot_area > 0 else None

k1, k2, k3, k4 = st.columns(4)
k1.metric(f"Số quốc gia có số liệu ({int(focus_year)})", f"{len(yr_df)}")
k2.metric(f"Tổng sản lượng cặp hợp lệ ({int(focus_year)})", fmt_num(tot_prod / 1e6, 2, " tr tấn"))
k3.metric(f"Tổng diện tích cặp hợp lệ ({int(focus_year)})", fmt_num(tot_area / 1e6, 2, " tr ha"))
k4.metric(f"Năng suất gia quyền ({int(focus_year)})", fmt_num(weighted_yield, 0, " kg/ha"))

available_countries = sorted(df["area_name_vi"].dropna().unique().tolist())
default_countries = [c for c in ["Việt Nam", "Ấn Độ", "Thái Lan", "Indonesia", "Pakistan"] if c in available_countries]
if not default_countries:
    default_countries = available_countries[:5]
selected_countries = st.multiselect(
    "Chọn quốc gia so sánh xu hướng",
    options=available_countries,
    default=default_countries,
)

metric_map = {
    "Sản lượng (tấn)": "production_t",
    "Diện tích thu hoạch (ha)": "area_ha",
    "Năng suất tự tính (kg/ha)": "computed_yield_kg_ha",
}
chosen_label = st.selectbox("Chỉ tiêu hiển thị", list(metric_map.keys()))
metric_col = metric_map[chosen_label]

col_l, col_r = st.columns(2)
with col_l:
    trend_df = df[df["area_name_vi"].isin(selected_countries)].copy() if selected_countries else df.iloc[0:0]
    if not trend_df.empty:
        fig_trend = px.line(
            trend_df,
            x="year",
            y=metric_col,
            color="area_name_vi",
            labels={"year": "Năm", metric_col: chosen_label, "area_name_vi": "Quốc gia"},
        )
        render_plotly_chart(
            fig_trend,
            f"Xu hướng {chosen_label}",
            chosen_label,
            "Năm",
            height=430,
            title_max_chars=46,
        )
    else:
        render_empty_notice("Hãy chọn ít nhất 1 quốc gia để xem xu hướng.")

with col_r:
    rank_df = yr_df.dropna(subset=[metric_col]).sort_values(metric_col, ascending=False).head(15)
    if not rank_df.empty:
        rank_plot = rank_df.sort_values(metric_col, ascending=True)
        fig_rank = px.bar(
            rank_plot,
            x=metric_col,
            y="area_name_vi",
            orientation="h",
            color_discrete_sequence=[PALETTE["teal"]],
            labels={metric_col: chosen_label, "area_name_vi": "Quốc gia"},
        )
        render_plotly_chart(
            fig_rank,
            f"Top {len(rank_plot)} quốc gia — {chosen_label} ({int(focus_year)})",
            "Quốc gia",
            chosen_label,
            height=430,
            hovermode="y unified",
            show_legend=False,
            title_max_chars=46,
        )
    else:
        render_empty_notice(f"Không có dữ liệu xếp hạng năm {int(focus_year)}.")

scat_df = yr_df.dropna(subset=["area_ha", "computed_yield_kg_ha", "production_t"]).copy()
scat_df = scat_df[scat_df["production_t"] > 0]
if not scat_df.empty:
    fig_scat = px.scatter(
        scat_df,
        x="area_ha",
        y="computed_yield_kg_ha",
        size="production_t",
        hover_name="area_name_vi",
        color="is_core_asia_5",
        color_discrete_map={True: PALETTE["gold"], False: PALETTE["teal"]},
        labels={
            "area_ha": "Diện tích thu hoạch (ha)",
            "computed_yield_kg_ha": "Năng suất tự tính (kg/ha)",
            "production_t": "Sản lượng (tấn)",
            "is_core_asia_5": "Core Asia 5",
        },
    )
    render_plotly_chart(
        fig_scat,
        f"Tương quan Diện tích vs Năng suất ({int(focus_year)}) — kích thước theo Sản lượng",
        "Năng suất (kg/ha)",
        "Diện tích thu hoạch (ha)",
        height=430,
        hovermode="closest",
        title_max_chars=74,
    )

render_guardrail_note(
    "Chỉ lấy mã quốc gia atomic (`is_country_scope = TRUE`), không cộng gộp với mã tổng hợp vùng/thế giới M49. "
    "Năng suất gia quyền dùng công thức `1000 × SUM(paired_production_t) / SUM(paired_area_ha)`, tuyệt đối không dùng AVG của năng suất."
)

st.subheader("Bảng dữ liệu chi tiết")
show_cols = [
    "year", "area_code", "area_name_vi", "production_t", "area_ha",
    "reported_yield_kg_ha", "computed_yield_kg_ha", "is_core_asia_5",
]
st.dataframe(df[show_cols], use_container_width=True, hide_index=True)
render_download_csv(df[show_cols], "fao_production.csv", key="dl_fao")
