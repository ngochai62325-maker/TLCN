"""Trang 7: Dự báo Giá gạo 1-bước (2023–2025) & So sánh Sai số Mô hình."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from services import labels
from ui.cache import cached_forecast_metrics_1step, cached_forecast_predictions_1step, run_safe_query
from ui.components import (
    MODEL_COLORS,
    PALETTE,
    fmt_num,
    render_dataframe,
    render_download_csv,
    render_empty_notice,
    render_plotly_chart,
)

st.title("Dự báo Giá gạo 1-bước & So sánh Mô hình")
st.caption("Chuỗi mục tiêu: Gạo Việt Nam 5% tấm (World Bank) — đánh giá ngoài mẫu theo từng giai đoạn kiểm thử 2023–2025.")

df_metrics = run_safe_query(cached_forecast_metrics_1step)
df_pred = run_safe_query(cached_forecast_predictions_1step)

if df_metrics is None or df_pred is None:
    st.stop()
if df_metrics.empty or df_pred.empty:
    render_empty_notice("Chưa có dữ liệu dự báo 1-bước trong `iceberg.bi_serving`.")
    st.stop()

f1, f2 = st.columns([1, 2])
period_opts = df_metrics[["eval_period", "eval_period_vi"]].drop_duplicates().to_dict("records")
period_labels = {r["eval_period_vi"]: r["eval_period"] for r in period_opts}
sel_period_label = f1.selectbox("Giai đoạn đánh giá", list(period_labels.keys()))
sel_period = period_labels[sel_period_label]

all_models = df_pred[["model_name", "model_label_vi"]].drop_duplicates().sort_values("model_name").to_dict("records")
model_label_map = {r["model_name"]: r["model_label_vi"] for r in all_models}
sel_models = f2.multiselect(
    "Chọn mô hình hiển thị",
    options=[r["model_name"] for r in all_models],
    default=[r["model_name"] for r in all_models],
    format_func=lambda m: model_label_map.get(m, m),
)

m_sub = df_metrics[df_metrics["eval_period"] == sel_period].sort_values("mae").copy()
p_sub = df_pred[df_pred["model_name"].isin(sel_models)].copy() if sel_models else df_pred.iloc[0:0]
# Đồng bộ cả 2 biểu đồ đường và bảng chi tiết theo đúng giai đoạn đánh giá đang chọn.
p_sub = labels.filter_predictions_by_eval_period(p_sub, sel_period)
if not p_sub.empty:
    p_sub["month_date"] = pd.to_datetime(p_sub["month_date"])

if not m_sub.empty:
    best = m_sub.iloc[0]
    k1, k2, k3, k4 = st.columns([1.3, 1.0, 1.0, 1.0])
    k1.metric("Mô hình tốt nhất (MAE)", best["model_label_vi"])
    k2.metric("MAE thấp nhất", fmt_num(best["mae"], 2, " USD/tấn"))
    k3.metric("RMSE", fmt_num(best["rmse"], 2, " USD/tấn"))
    k4.metric("MAPE", fmt_num(best["mape"], 2, "%"))

if not p_sub.empty:
    actual_df = (
        p_sub[["month_date", "actual_usd_t"]]
        .dropna(subset=["actual_usd_t"])
        .drop_duplicates("month_date")
        .sort_values("month_date")
    )
    fig_line = go.Figure()
    fig_line.add_trace(
        go.Scatter(
            x=actual_df["month_date"],
            y=actual_df["actual_usd_t"],
            name="Giá thực tế (USD/tấn)",
            mode="lines+markers",
            line=dict(color="#0F172A", width=3),
        )
    )
    for m_name, grp in p_sub.sort_values("month_date").groupby("model_name"):
        fig_line.add_trace(
            go.Scatter(
                x=grp["month_date"],
                y=grp["predicted_usd_t"],
                name=model_label_map.get(m_name, m_name),
                mode="lines",
                line=dict(color=MODEL_COLORS.get(m_name, PALETTE["slate"]), width=2, dash="dash"),
            )
        )
    render_plotly_chart(
        fig_line,
        f"So sánh Giá thực tế vs Dự báo 1-bước — {sel_period_label}",
        "USD/tấn",
        "Tháng",
        height=490,
        legend_y=-0.30,
        title_max_chars=58,
        xaxis_tickformat="%m/%Y",
    )

col_l, col_r = st.columns(2)
with col_l:
    metric_label_map = {
        "mae": "MAE (USD/tấn)",
        "rmse": "RMSE (USD/tấn)",
        "mape": "MAPE (%)",
    }
    metric_choice = st.selectbox("Chỉ số sai số so sánh", list(metric_label_map.keys()), format_func=lambda k: metric_label_map[k])
    fig_bar = px.bar(
        m_sub.sort_values(metric_choice),
        x="model_label_vi",
        y=metric_choice,
        color="model_name",
        color_discrete_map=MODEL_COLORS,
        text_auto=".2f",
        labels={"model_label_vi": "Mô hình", metric_choice: metric_label_map[metric_choice]},
    )
    fig_bar.update_traces(cliponaxis=False)
    render_plotly_chart(
        fig_bar,
        f"So sánh {metric_choice.upper()} — {sel_period_label}",
        metric_label_map[metric_choice],
        "Mô hình",
        height=420,
        hovermode="x",
        show_legend=False,
        extra_top_margin=16,
        title_max_chars=40,
    )

with col_r:
    if not p_sub.empty:
        fig_err = px.line(
            p_sub.sort_values("month_date"),
            x="month_date",
            y="error_usd_t",
            color="model_label_vi",
            labels={"month_date": "Tháng", "error_usd_t": "Sai số (Thực tế − Dự báo, USD/tấn)", "model_label_vi": "Mô hình"},
        )
        fig_err.add_hline(y=0, line_dash="dot", line_color="#64748B")
        render_plotly_chart(
            fig_err,
            f"Diễn biến sai số dự báo theo tháng — {sel_period_label}",
            "USD/tấn",
            "Tháng",
            height=460,
            legend_y=-0.30,
            title_max_chars=40,
            xaxis_tickformat="%m/%Y",
        )
    else:
        render_empty_notice("Chọn ít nhất một mô hình.")

st.subheader("Bảng tổng hợp sai số")
render_dataframe(
    m_sub,
    column_order=["model_label_vi", "eval_period_vi", "n_months", "mae", "rmse", "mape"],
    column_config={
        "model_label_vi": st.column_config.TextColumn("Mô hình"),
        "eval_period_vi": st.column_config.TextColumn("Giai đoạn đánh giá"),
        "n_months": st.column_config.NumberColumn("Số tháng", format="%d"),
        "mae": st.column_config.NumberColumn("MAE (USD/tấn)", format="%.2f"),
        "rmse": st.column_config.NumberColumn("RMSE (USD/tấn)", format="%.2f"),
        "mape": st.column_config.NumberColumn("MAPE (%)", format="%.2f%%"),
    },
)
render_download_csv(m_sub, f"forecast_metrics_1step_{sel_period}.csv", key="dl_fc1_metrics")

with st.expander("Bảng chi tiết dự báo từng tháng"):
    render_dataframe(
        p_sub,
        column_order=["month_date", "model_label_vi", "actual_usd_t", "predicted_usd_t", "error_usd_t", "abs_pct_error"],
        column_config={
            "month_date": st.column_config.DateColumn("Tháng", format="MM/YYYY"),
            "model_label_vi": st.column_config.TextColumn("Mô hình"),
            "actual_usd_t": st.column_config.NumberColumn("Thực tế (USD/tấn)", format="%,.2f"),
            "predicted_usd_t": st.column_config.NumberColumn("Dự báo (USD/tấn)", format="%,.2f"),
            "error_usd_t": st.column_config.NumberColumn("Sai số (USD/tấn)", format="%.2f"),
            "abs_pct_error": st.column_config.NumberColumn("APE (%)", format="%.2f%%"),
        },
    )
    render_download_csv(p_sub, f"forecast_predictions_1step_{sel_period}.csv", key="dl_fc1_pred")
