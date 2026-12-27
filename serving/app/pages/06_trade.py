"""Trang 6: Thương mại Song phương Việt Nam (`v_trade_vn_bilateral`)."""
from __future__ import annotations

import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ui.cache import cached_trade_bilateral, run_safe_query
from ui.components import (
    PALETTE,
    fmt_num,
    render_dataframe,
    render_download_csv,
    render_empty_notice,
    render_guardrail_note,
    render_plotly_chart,
)

st.title("Thương mại Song phương Gạo Việt Nam (FAOSTAT)")
st.caption("Nguồn: FAOSTAT thương mại song phương (Việt Nam mã 704, gạo xay xát CPC 23161.02, 2012–2023).")

f1, f2, f3, f4 = st.columns([2, 1.2, 1, 1])
y_range = f1.slider("Khoảng năm", min_value=2012, max_value=2023, value=(2015, 2023), key="tr_years")
dir_label = f2.radio("Chiều thương mại (không cộng gộp)", ["Xuất khẩu", "Nhập khẩu"], horizontal=True)
direction = "export" if dir_label == "Xuất khẩu" else "import"
core_only = f3.checkbox("Chỉ 7 đối tác cốt lõi", value=False)
focus_yr = f4.number_input("Năm xếp hạng", min_value=2012, max_value=2023, value=2023, step=1)

df = run_safe_query(
    cached_trade_bilateral,
    year_min=y_range[0],
    year_max=y_range[1],
    direction=direction,
    core_only=core_only,
)
if df is None:
    st.stop()
if df.empty:
    render_empty_notice()
    st.stop()

df = df.copy()
df["core_label_vi"] = df["is_core_7_partners"].map(lambda v: "Đối tác cốt lõi" if bool(v) else "Khác")

yr_df = df[df["year"] == int(focus_yr)].copy()
paired_val = yr_df["paired_value_usd"].sum()
paired_qty = yr_df["paired_quantity_t"].sum()
weighted_uv = (paired_val / paired_qty) if paired_qty > 0 else None

total_qty_yr = yr_df["quantity_t"].dropna().sum()
total_val_yr = yr_df["value_usd"].dropna().sum()
hhi = None
if total_val_yr > 0:
    shares = yr_df.groupby("partner_code")["value_usd"].sum() / total_val_yr
    hhi = float((shares ** 2).sum() * 10000.0)

k1, k2, k3, k4 = st.columns(4)
k1.metric(f"Kim ngạch {dir_label} ({int(focus_yr)})", fmt_num(total_val_yr / 1e9, 2, " tỷ USD"))
k2.metric(f"Sản lượng {dir_label} ({int(focus_yr)})", fmt_num(total_qty_yr / 1e6, 2, " triệu tấn"))
k3.metric(f"Đơn giá gia quyền ({int(focus_yr)})", fmt_num(weighted_uv, 1, " USD/tấn"))
k4.metric(f"Chỉ số tập trung HHI ({int(focus_yr)})", fmt_num(hhi, 0))

col_l, col_r = st.columns(2)
with col_l:
    yr_grp = (
        df.groupby("year", as_index=False)
        .agg(
            value_usd=("value_usd", "sum"),
            quantity_t=("quantity_t", "sum"),
            paired_value_usd=("paired_value_usd", "sum"),
            paired_quantity_t=("paired_quantity_t", "sum"),
        )
        .sort_values("year")
    )
    yr_grp["weighted_uv"] = yr_grp["paired_value_usd"] / yr_grp["paired_quantity_t"].where(yr_grp["paired_quantity_t"] > 0)
    fig_yr = go.Figure()
    fig_yr.add_trace(
        go.Bar(
            x=yr_grp["year"],
            y=yr_grp["value_usd"] / 1e9,
            name="Kim ngạch (tỷ USD)",
            marker_color=PALETTE["teal"],
        )
    )
    fig_yr.add_trace(
        go.Scatter(
            x=yr_grp["year"],
            y=yr_grp["weighted_uv"],
            name="Đơn giá gia quyền (USD/tấn)",
            mode="lines+markers",
            yaxis="y2",
            line=dict(color=PALETTE["gold"], width=2.5),
        )
    )
    fig_yr.update_layout(
        yaxis2=dict(
            title="USD/tấn",
            overlaying="y",
            side="right",
            showgrid=False,
            automargin=True,
            nticks=5,
            tickformat=",.0f",
        )
    )
    render_plotly_chart(
        fig_yr,
        f"Kim ngạch & Đơn giá gia quyền {dir_label} theo năm",
        "Tỷ USD",
        "Năm",
        height=450,
        title_max_chars=38,
        right_margin=64,
    )

with col_r:
    top_partners = yr_df.dropna(subset=["value_usd"]).sort_values("value_usd", ascending=False).head(12)
    if not top_partners.empty:
        tp_plot = top_partners.sort_values("value_usd", ascending=True)
        fig_tp = px.bar(
            tp_plot,
            x=tp_plot["value_usd"] / 1e6,
            y="partner_name_vi",
            orientation="h",
            color_discrete_sequence=[PALETTE["blue"] if direction == "import" else PALETTE["teal"]],
            labels={"x": "Triệu USD", "partner_name_vi": "Đối tác"},
        )
        render_plotly_chart(
            fig_tp,
            f"Top {len(tp_plot)} đối tác {dir_label} ({int(focus_yr)})",
            "Đối tác",
            "Triệu USD",
            height=450,
            hovermode="y unified",
            show_legend=False,
            title_max_chars=38,
        )
    else:
        render_empty_notice(f"Không có dữ liệu đối tác năm {int(focus_yr)}.")

render_guardrail_note(
    "Không cộng gộp chiều Xuất khẩu và Nhập khẩu. Đơn giá gia quyền luôn tính bằng `SUM(paired_value_usd) / SUM(paired_quantity_t)` "
    "(không lấy trung bình cộng từng dòng). HHI > 2,500 thể hiện mức độ tập trung thị trường cao."
)

show_cols = [
    "year", "partner_code", "partner_name_vi", "direction_vi",
    "quantity_t", "value_usd", "unit_value_usd_t", "core_label_vi",
]
render_dataframe(
    df[show_cols],
    column_config={
        "year": st.column_config.NumberColumn("Năm", format="%d"),
        "partner_code": st.column_config.TextColumn("Mã M49"),
        "partner_name_vi": st.column_config.TextColumn("Đối tác"),
        "direction_vi": st.column_config.TextColumn("Chiều"),
        "quantity_t": st.column_config.NumberColumn("Khối lượng (tấn)", format="%,.1f"),
        "value_usd": st.column_config.NumberColumn("Kim ngạch (USD)", format="%,.0f"),
        "unit_value_usd_t": st.column_config.NumberColumn("Đơn giá (USD/tấn)", format="%,.1f"),
        "core_label_vi": st.column_config.TextColumn("Nhóm đối tác"),
    },
)
csv_cols = [
    "year", "partner_code", "partner_name_vi", "direction_vi",
    "quantity_t", "value_usd", "unit_value_usd_t", "is_core_7_partners",
]
render_download_csv(df[csv_cols], f"trade_vn_{direction}.csv", key="dl_trade")
