"""Trang 8: Dự báo Đa bước 1–6T & Triển vọng Năm 2026."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from services import labels
from ui.cache import (
    cached_forecast_direct_vs_recursive,
    cached_forecast_future_2026,
    cached_forecast_mh_metrics,
    cached_forecast_mh_predictions,
    run_safe_query,
)
from ui.components import (
    MODEL_COLORS,
    PALETTE,
    fmt_num,
    hex_to_rgba,
    render_dataframe,
    render_download_csv,
    render_empty_notice,
    render_guardrail_note,
    render_plotly_chart,
)

st.title("Dự báo Đa bước 1–6T & Năm 2026")
st.caption("Nguồn: 4 bảng dự báo đa bước trong `iceberg.bi_serving`.")

tab_2026, tab_mh = st.tabs([
    "Dự báo 01–06/2026 (CI 95%)",
    "Backtest h=1..6 & Direct vs Recursive",
])

with tab_2026:
    c1, c2 = st.columns([1.1, 2])
    strat_26 = c1.radio(
        "Chiến lược dự báo",
        options=["direct", "recursive"],
        format_func=lambda s: "Trực tiếp (Direct)" if s == "direct" else "Đệ quy (Recursive)",
        horizontal=True,
        key="f26_strat",
    )
    strat_26_label = "Trực tiếp (Direct)" if strat_26 == "direct" else "Đệ quy (Recursive)"
    df_26 = run_safe_query(cached_forecast_future_2026, strategy=strat_26)
    if df_26 is None:
        st.stop()
    if df_26.empty:
        render_empty_notice("Chưa có dữ liệu dự báo 2026 trong `iceberg.bi_serving`.")
    else:
        df_26 = df_26.copy()
        df_26["month_date"] = pd.to_datetime(df_26["month_date"])
        df_26["pi_method_vi"] = df_26["pi_method"].map(labels.localize_pi_method)
        df_26["origin_label"] = df_26["origin_month_key"].map(labels.format_month_key)
        models_26 = df_26[["model_name", "model_label_vi"]].drop_duplicates().to_dict("records")
        lbl_26 = {r["model_name"]: r["model_label_vi"] for r in models_26}
        default_m26 = [m for m in ["sarimax_exog", "sarima", "xgb_competitor"] if m in lbl_26] or list(lbl_26.keys())[:2]
        sel_m26 = c2.multiselect("Mô hình hiển thị", list(lbl_26.keys()), default=default_m26, format_func=lambda m: lbl_26[m], key="f26_models")
        show_ci = st.checkbox("Hiển thị dải khoảng tin cậy 95%", value=True, key="f26_ci")

        sub_26 = df_26[df_26["model_name"].isin(sel_m26)].sort_values(["model_name", "horizon"]) if sel_m26 else df_26.iloc[0:0]
        if not sub_26.empty:
            lead_model = "sarimax_exog" if "sarimax_exog" in sub_26["model_name"].unique() else sub_26["model_name"].iloc[0]
            lead_df = sub_26[sub_26["model_name"] == lead_model].sort_values("horizon")
            k1, k2, k3, k4 = st.columns([1.3, 1.0, 1.0, 1.35])
            k1.metric("Mô hình tiêu điểm", lbl_26.get(lead_model, lead_model))
            k2.metric("Dự báo 01/2026 (h=1)", fmt_num(lead_df.iloc[0]["predicted_usd_t"], 1, " USD/tấn"))
            k3.metric("Dự báo 06/2026 (h=6)", fmt_num(lead_df.iloc[-1]["predicted_usd_t"], 1, " USD/tấn"))
            if pd.notna(lead_df.iloc[-1]["lower_95"]) and pd.notna(lead_df.iloc[-1]["upper_95"]):
                k4.metric(
                    "Khoảng tin cậy 95% (06/2026)",
                    f"{fmt_num(lead_df.iloc[-1]['lower_95'], 1)} – {fmt_num(lead_df.iloc[-1]['upper_95'], 1)} USD/tấn",
                )
            else:
                k4.metric("Khoảng tin cậy 95% (06/2026)", "—")

            fig_26 = go.Figure()
            for m_name, grp in sub_26.groupby("model_name"):
                color = MODEL_COLORS.get(m_name, PALETTE["teal"])
                if show_ci and grp["lower_95"].notna().any() and grp["upper_95"].notna().any():
                    ci_grp = grp.dropna(subset=["lower_95", "upper_95"])
                    fig_26.add_trace(
                        go.Scatter(
                            x=pd.concat([ci_grp["month_date"], ci_grp["month_date"].iloc[::-1]]),
                            y=pd.concat([ci_grp["upper_95"], ci_grp["lower_95"].iloc[::-1]]),
                            fill="toself",
                            fillcolor=hex_to_rgba(color, 0.14),
                            line=dict(color="rgba(0,0,0,0)"),
                            hoverinfo="skip",
                            name=f"CI 95% ({lbl_26.get(m_name, m_name)})",
                            showlegend=False,
                        )
                    )
                fig_26.add_trace(
                    go.Scatter(
                        x=grp["month_date"],
                        y=grp["predicted_usd_t"],
                        name=lbl_26.get(m_name, m_name),
                        mode="lines+markers",
                        line=dict(color=color, width=2.5),
                    )
                )
            render_plotly_chart(
                fig_26,
                f"Quỹ đạo dự báo giá gạo VN 5% tấm (01–06/2026) — {strat_26_label}",
                "USD/tấn",
                "Tháng dự báo",
                height=480,
                legend_y=-0.30,
                title_max_chars=58,
                xaxis_tickformat="%m/%Y",
            )
        else:
            render_empty_notice("Chọn ít nhất 1 mô hình.")

        render_dataframe(
            sub_26,
            column_order=["month_date", "horizon", "model_label_vi", "strategy_vi", "origin_label", "predicted_usd_t", "lower_95", "upper_95", "pi_method_vi"],
            column_config={
                "month_date": st.column_config.DateColumn("Tháng dự báo", format="MM/YYYY"),
                "horizon": st.column_config.NumberColumn("Bước (tháng)", format="%d"),
                "model_label_vi": st.column_config.TextColumn("Mô hình"),
                "strategy_vi": st.column_config.TextColumn("Chiến lược"),
                "origin_label": st.column_config.TextColumn("Mốc gốc"),
                "predicted_usd_t": st.column_config.NumberColumn("Dự báo (USD/tấn)", format="%,.2f"),
                "lower_95": st.column_config.NumberColumn("Cận dưới 95%", format="%,.2f"),
                "upper_95": st.column_config.NumberColumn("Cận trên 95%", format="%,.2f"),
                "pi_method_vi": st.column_config.TextColumn("Phương pháp CI"),
            },
        )
        render_download_csv(
            sub_26.drop(columns=["pi_method_vi", "origin_label"], errors="ignore"),
            f"forecast_future_2026_{strat_26}.csv",
            key="dl_f26",
        )

with tab_mh:
    m1, m2, m3 = st.columns(3)
    strat_mh = m1.selectbox(
        "Chiến lược backtest",
        options=["direct", "recursive"],
        format_func=lambda s: "Trực tiếp (Direct)" if s == "direct" else "Đệ quy (Recursive)",
        key="mh_strat",
    )
    strat_mh_label = "Trực tiếp" if strat_mh == "direct" else "Đệ quy"
    horizon_mh = m2.slider("Độ xa dự báo (horizon h, tháng)", min_value=1, max_value=6, value=3, key="mh_h")
    df_mh_metrics = run_safe_query(cached_forecast_mh_metrics, strategy=strat_mh)
    df_dvr = run_safe_query(cached_forecast_direct_vs_recursive)

    if df_mh_metrics is None or df_dvr is None:
        st.stop()

    ep_opts = df_mh_metrics[["eval_period", "eval_period_vi"]].drop_duplicates().to_dict("records") if not df_mh_metrics.empty else []
    ep_map = {r["eval_period_vi"]: r["eval_period"] for r in ep_opts}
    sel_ep_label = m3.selectbox("Giai đoạn đánh giá", list(ep_map.keys()) if ep_map else ["—"], key="mh_ep")
    sel_ep = ep_map.get(sel_ep_label)

    df_mh_pred = run_safe_query(cached_forecast_mh_predictions, strategy=strat_mh, horizon=int(horizon_mh))
    if df_mh_pred is not None and not df_mh_pred.empty:
        df_mh_pred = df_mh_pred.copy()
        df_mh_pred["month_date"] = pd.to_datetime(df_mh_pred["month_date"])
        mh_models = sorted(df_mh_pred["model_name"].unique().tolist())
        lbl_mh = dict(zip(df_mh_pred["model_name"], df_mh_pred["model_label_vi"]))
        sel_mh_model = st.selectbox("Mô hình xem backtest + CI 95%", mh_models, format_func=lambda m: lbl_mh.get(m, m), key="mh_model")
        one_m = df_mh_pred[df_mh_pred["model_name"] == sel_mh_model].sort_values("month_date")

        fig_bt = go.Figure()
        if one_m["lower_95"].notna().any() and one_m["upper_95"].notna().any():
            ci_bt = one_m.dropna(subset=["lower_95", "upper_95"])
            fig_bt.add_trace(
                go.Scatter(
                    x=pd.concat([ci_bt["month_date"], ci_bt["month_date"].iloc[::-1]]),
                    y=pd.concat([ci_bt["upper_95"], ci_bt["lower_95"].iloc[::-1]]),
                    fill="toself",
                    fillcolor=hex_to_rgba(MODEL_COLORS.get(sel_mh_model, PALETTE["teal"]), 0.16),
                    line=dict(color="rgba(0,0,0,0)"),
                    hoverinfo="skip",
                    name="Khoảng tin cậy 95%",
                )
            )
        fig_bt.add_trace(
            go.Scatter(x=one_m["month_date"], y=one_m["actual_usd_t"], name="Thực tế", mode="lines+markers", line=dict(color="#0F172A", width=2.5))
        )
        fig_bt.add_trace(
            go.Scatter(
                x=one_m["month_date"],
                y=one_m["predicted_usd_t"],
                name=f"Dự báo h={int(horizon_mh)}",
                mode="lines",
                line=dict(color=MODEL_COLORS.get(sel_mh_model, PALETTE["teal"]), width=2.2, dash="dash"),
            )
        )
        render_plotly_chart(
            fig_bt,
            f"Backtest h={int(horizon_mh)} tháng ({strat_mh_label}) — {lbl_mh.get(sel_mh_model, sel_mh_model)}",
            "USD/tấn",
            "Tháng",
            height=470,
            legend_y=-0.30,
            title_max_chars=58,
            xaxis_tickformat="%m/%Y",
        )

    col_h1, col_h2 = st.columns(2)
    with col_h1:
        mm_sub = df_mh_metrics[df_mh_metrics["eval_period"] == sel_ep].copy() if sel_ep else df_mh_metrics.copy()
        if not mm_sub.empty:
            heat_metric_map = {
                "mae": "MAE (USD/tấn)",
                "mase_vs_naive_h": "MASE (so với Naive)",
                "mape": "MAPE (%)",
            }
            heat_metric = st.selectbox(
                "Chỉ số Heatmap",
                list(heat_metric_map.keys()),
                format_func=lambda k: heat_metric_map[k],
                key="mh_heat",
            )
            piv_h = mm_sub.pivot_table(index="model_label_vi", columns="horizon", values=heat_metric, aggfunc="first")
            piv_h = piv_h.reindex(columns=sorted(piv_h.columns))
            piv_h.columns = [str(int(c)) for c in piv_h.columns]
            fig_h = px.imshow(
                piv_h,
                text_auto=".2f",
                aspect="auto",
                color_continuous_scale="YlGnBu",
                labels=dict(x="Bước dự báo (tháng)", y="Mô hình", color=heat_metric_map[heat_metric]),
            )
            fig_h.update_xaxes(type="category", dtick=1)
            fig_h.update_traces(textfont=dict(size=12))
            render_plotly_chart(
                fig_h,
                f"Heatmap {heat_metric_map[heat_metric]} theo Mô hình × Bước ({sel_ep_label})",
                "Mô hình",
                "Bước dự báo (tháng)",
                height=420,
                hovermode="closest",
                show_legend=False,
                extra_top_margin=8,
                title_max_chars=38,
            )
        else:
            render_empty_notice()

    with col_h2:
        dvr_sub = df_dvr[df_dvr["eval_period"] == sel_ep].copy() if sel_ep else df_dvr.copy()
        if not dvr_sub.empty:
            dvr_sub["winner_vi"] = dvr_sub["winner"].map(labels.localize_winner)
            dvr_h = dvr_sub[dvr_sub["horizon"] == int(horizon_mh)]
            max_mae = float(pd.concat([dvr_h["direct_mae"], dvr_h["recursive_mae"]]).dropna().max()) if not dvr_h.empty else 0.0
            fig_dvr = go.Figure()
            fig_dvr.add_trace(
                go.Bar(
                    x=dvr_h["model_label_vi"],
                    y=dvr_h["direct_mae"],
                    name="Trực tiếp (MAE)",
                    marker_color=PALETTE["teal"],
                    text=dvr_h["direct_mae"].map(lambda v: f"{v:.1f}"),
                    textposition="outside",
                    cliponaxis=False,
                )
            )
            fig_dvr.add_trace(
                go.Bar(
                    x=dvr_h["model_label_vi"],
                    y=dvr_h["recursive_mae"],
                    name="Đệ quy (MAE)",
                    marker_color=PALETTE["gold"],
                    text=dvr_h["recursive_mae"].map(lambda v: f"{v:.1f}"),
                    textposition="outside",
                    cliponaxis=False,
                )
            )
            fig_dvr.update_layout(
                barmode="group",
                yaxis=dict(rangemode="tozero", range=[0, max_mae * 1.22] if max_mae > 0 else None),
            )
            render_plotly_chart(
                fig_dvr,
                f"So sánh Trực tiếp vs Đệ quy MAE (h={int(horizon_mh)}, {sel_ep_label})",
                "MAE (USD/tấn)",
                "Mô hình",
                height=440,
                hovermode="x",
                legend_position="top",
                title_max_chars=38,
            )
        else:
            render_empty_notice()

    st.subheader("Bảng đối chiếu Trực tiếp vs Đệ quy")
    dvr_tbl = dvr_sub if not df_dvr.empty else df_dvr
    render_dataframe(
        dvr_tbl,
        column_order=["horizon", "model_label_vi", "eval_period_vi", "n_months", "direct_mae", "recursive_mae", "delta_mae_rec_minus_dir", "winner_vi"],
        column_config={
            "horizon": st.column_config.NumberColumn("Bước (tháng)", format="%d"),
            "model_label_vi": st.column_config.TextColumn("Mô hình"),
            "eval_period_vi": st.column_config.TextColumn("Giai đoạn"),
            "n_months": st.column_config.NumberColumn("Số tháng", format="%d"),
            "direct_mae": st.column_config.NumberColumn("MAE Trực tiếp", format="%.2f"),
            "recursive_mae": st.column_config.NumberColumn("MAE Đệ quy", format="%.2f"),
            "delta_mae_rec_minus_dir": st.column_config.NumberColumn("Chênh lệch (ĐQ − TT)", format="%.2f"),
            "winner_vi": st.column_config.TextColumn("Tốt hơn"),
        },
    )
    render_download_csv(
        dvr_tbl.drop(columns=["winner_vi"], errors="ignore"),
        f"direct_vs_recursive_{sel_ep or 'all'}.csv",
        key="dl_dvr",
    )
    render_guardrail_note(
        "Lưu ý: Mô hình Naive (bước ngẫu nhiên giữ nguyên giá mốc gốc ŷ(t+h) = y(t)) và SARIMA đơn biến có dự báo đa bước đồng nhất về mặt toán học ở cả hai chiến lược nên luôn Hòa (chênh lệch = 0); tại h=1 mọi mô hình đều Hòa vì 1 bước là như nhau. Sự khác biệt Trực tiếp vs Đệ quy chỉ phát sinh từ h=2..6 trên 3 mô hình có biến trễ/ngoại sinh (XGBoost Cơ bản, XGBoost Đối thủ, SARIMAX Ngoại sinh)."
    )

    with st.expander("Bảng sai số đa bước chi tiết"):
        mm_tbl = mm_sub if not df_mh_metrics.empty else df_mh_metrics
        render_dataframe(
            mm_tbl,
            column_order=["strategy_vi", "horizon", "model_label_vi", "eval_period_vi", "n_months", "mae", "rmse", "mape", "mase_vs_naive_h"],
            column_config={
                "strategy_vi": st.column_config.TextColumn("Chiến lược"),
                "horizon": st.column_config.NumberColumn("Bước (tháng)", format="%d"),
                "model_label_vi": st.column_config.TextColumn("Mô hình"),
                "eval_period_vi": st.column_config.TextColumn("Giai đoạn"),
                "n_months": st.column_config.NumberColumn("Số tháng", format="%d"),
                "mae": st.column_config.NumberColumn("MAE (USD/tấn)", format="%.2f"),
                "rmse": st.column_config.NumberColumn("RMSE (USD/tấn)", format="%.2f"),
                "mape": st.column_config.NumberColumn("MAPE (%)", format="%.2f%%"),
                "mase_vs_naive_h": st.column_config.NumberColumn("MASE (vs Naive)", format="%.4f"),
            },
        )
        render_download_csv(mm_tbl, f"multi_horizon_metrics_{strat_mh}.csv", key="dl_mhm")
