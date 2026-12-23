"""Trang 8: Dự báo Đa bước 1–6T, Năm 2026 & Kiểm định Chống rò rỉ DQ19."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ui.cache import (
    cached_dq19_reports,
    cached_forecast_direct_vs_recursive,
    cached_forecast_future_2026,
    cached_forecast_mh_metrics,
    cached_forecast_mh_predictions,
    run_safe_query,
)
from ui.components import MODEL_COLORS, PALETTE, fmt_num, hex_to_rgba, render_download_csv, render_empty_notice, render_plotly_chart

st.title("Dự báo Đa bước 1–6T, Năm 2026 & Kiểm định DQ19")
st.caption("Nguồn: 4 bảng đa bước trong `iceberg.bi_serving` + báo cáo JSON DQ19 (read-only mount `/data/forecast`).")

tab_2026, tab_mh, tab_dq19 = st.tabs([
    "Dự báo 01–06/2026 (CI 95%)",
    "Backtest h=1..6 & Direct vs Recursive",
    "Kiểm định Chống rò rỉ DQ19",
])

with tab_2026:
    c1, c2 = st.columns([1, 2])
    strat_26 = c1.radio(
        "Chiến lược dự báo",
        options=["direct", "recursive"],
        format_func=lambda s: "Trực tiếp (Direct)" if s == "direct" else "Đệ quy (Recursive)",
        horizontal=True,
        key="f26_strat",
    )
    df_26 = run_safe_query(cached_forecast_future_2026, strategy=strat_26)
    if df_26 is None:
        st.stop()
    if df_26.empty:
        render_empty_notice("Chưa có dữ liệu dự báo 2026 trong `iceberg.bi_serving`.")
    else:
        df_26 = df_26.copy()
        df_26["month_date"] = pd.to_datetime(df_26["month_date"])
        models_26 = df_26[["model_name", "model_label_vi"]].drop_duplicates().to_dict("records")
        lbl_26 = {r["model_name"]: r["model_label_vi"] for r in models_26}
        default_m26 = [m for m in ["sarimax_exog", "sarima", "xgb_competitor"] if m in lbl_26] or list(lbl_26.keys())[:2]
        sel_m26 = c2.multiselect("Mô hình hiển thị", list(lbl_26.keys()), default=default_m26, format_func=lambda m: lbl_26[m], key="f26_models")
        show_ci = st.checkbox("Hiển thị dải khoảng tin cậy 95%", value=True, key="f26_ci")

        sub_26 = df_26[df_26["model_name"].isin(sel_m26)].sort_values(["model_name", "horizon"]) if sel_m26 else df_26.iloc[0:0]
        if not sub_26.empty:
            lead_model = "sarimax_exog" if "sarimax_exog" in sub_26["model_name"].unique() else sub_26["model_name"].iloc[0]
            lead_df = sub_26[sub_26["model_name"] == lead_model].sort_values("horizon")
            k1, k2, k3, k4 = st.columns(4)
            k1.metric("Mô hình tiêu điểm", lbl_26.get(lead_model, lead_model))
            k2.metric("Dự báo 01/2026 (h=1)", fmt_num(lead_df.iloc[0]["predicted_usd_t"], 1, " USD/t"))
            k3.metric("Dự báo 06/2026 (h=6)", fmt_num(lead_df.iloc[-1]["predicted_usd_t"], 1, " USD/t"))
            if pd.notna(lead_df.iloc[-1]["lower_95"]) and pd.notna(lead_df.iloc[-1]["upper_95"]):
                k4.metric(
                    "Khoảng tin cậy 95% (06/2026)",
                    f"{fmt_num(lead_df.iloc[-1]['lower_95'], 0)} – {fmt_num(lead_df.iloc[-1]['upper_95'], 0)}",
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
                f"Quỹ đạo dự báo giá gạo VN 5% tấm (01–06/2026) — {'Direct' if strat_26 == 'direct' else 'Recursive'}",
                "USD/tấn",
                "Tháng dự báo",
                height=450,
                title_max_chars=74,
            )
        else:
            render_empty_notice("Chọn ít nhất 1 mô hình.")

        st.dataframe(sub_26, use_container_width=True, hide_index=True)
        render_download_csv(sub_26, f"forecast_future_2026_{strat_26}.csv", key="dl_f26")

with tab_mh:
    m1, m2, m3 = st.columns(3)
    strat_mh = m1.selectbox(
        "Chiến lược backtest",
        options=["direct", "recursive"],
        format_func=lambda s: "Trực tiếp (Direct)" if s == "direct" else "Đệ quy (Recursive)",
        key="mh_strat",
    )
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
            f"Backtest h={int(horizon_mh)} tháng ({strat_mh}) — {lbl_mh.get(sel_mh_model, sel_mh_model)}",
            "USD/tấn",
            "Tháng",
            height=430,
            title_max_chars=74,
        )

    col_h1, col_h2 = st.columns(2)
    with col_h1:
        mm_sub = df_mh_metrics[df_mh_metrics["eval_period"] == sel_ep] if sel_ep else df_mh_metrics
        if not mm_sub.empty:
            heat_metric = st.selectbox("Chỉ số Heatmap", ["mae", "mase_vs_naive_h", "mape"], format_func=str.upper, key="mh_heat")
            piv_h = mm_sub.pivot_table(index="model_label_vi", columns="horizon", values=heat_metric, aggfunc="first")
            fig_h = px.imshow(
                piv_h,
                text_auto=".2f",
                aspect="auto",
                color_continuous_scale="Tealgrn_r",
                labels=dict(x="Horizon (tháng)", y="Mô hình", color=heat_metric.upper()),
            )
            render_plotly_chart(
                fig_h,
                f"Heatmap {heat_metric.upper()} theo Mô hình × Horizon ({sel_ep_label})",
                "Mô hình",
                "Horizon",
                height=390,
                hovermode="closest",
                show_legend=False,
                extra_top_margin=8,
                title_max_chars=46,
            )
        else:
            render_empty_notice()

    with col_h2:
        dvr_sub = df_dvr[df_dvr["eval_period"] == sel_ep] if sel_ep else df_dvr
        if not dvr_sub.empty:
            dvr_h = dvr_sub[dvr_sub["horizon"] == int(horizon_mh)]
            fig_dvr = go.Figure()
            fig_dvr.add_trace(go.Bar(x=dvr_h["model_label_vi"], y=dvr_h["direct_mae"], name="Direct MAE", marker_color=PALETTE["teal"]))
            fig_dvr.add_trace(go.Bar(x=dvr_h["model_label_vi"], y=dvr_h["recursive_mae"], name="Recursive MAE", marker_color=PALETTE["gold"]))
            fig_dvr.update_layout(barmode="group")
            render_plotly_chart(
                fig_dvr,
                f"So sánh Direct vs Recursive MAE (h={int(horizon_mh)}, {sel_ep_label})",
                "MAE (USD/t)",
                "Mô hình",
                height=410,
                hovermode="x",
                legend_position="top",
                title_max_chars=46,
            )
        else:
            render_empty_notice()

    st.subheader("Bảng đối chiếu Direct vs Recursive (`forecast_direct_vs_recursive`)")
    st.dataframe(dvr_sub if not df_dvr.empty else df_dvr, use_container_width=True, hide_index=True)
    render_download_csv(dvr_sub if not df_dvr.empty else df_dvr, f"direct_vs_recursive_{sel_ep or 'all'}.csv", key="dl_dvr")

    with st.expander("Bảng sai số đa bước chi tiết (`forecast_multi_horizon_metrics`)"):
        st.dataframe(mm_sub if not df_mh_metrics.empty else df_mh_metrics, use_container_width=True, hide_index=True)
        render_download_csv(mm_sub if not df_mh_metrics.empty else df_mh_metrics, f"multi_horizon_metrics_{strat_mh}.csv", key="dl_mhm")

with tab_dq19:
    reports = cached_dq19_reports()
    one_step = reports.get("one_step")
    multi_h = reports.get("multi_horizon")

    if not one_step and not multi_h:
        st.warning(
            f"Chưa tìm thấy báo cáo JSON DQ19 tại `{reports.get('audit_dir')}`. "
            "Hãy kiểm tra volume `./exports/forecast:/data/forecast:ro` trong `compose.yaml` "
            "hoặc chạy `python -m jobs.forecasting.run_pipeline --from mart --with-multi-horizon`."
        )
    else:
        b1, b2, b3, b4 = st.columns(4)
        s1_status = one_step.get("overall_status", "UNKNOWN") if one_step else "MISSING"
        mh_status = multi_h.get("overall_status", "UNKNOWN") if multi_h else "MISSING"
        b1.metric("DQ19 1-bước", s1_status)
        b2.metric("DQ19 Đa bước (1–6T)", mh_status)
        if one_step and "mart_dq19" in one_step:
            b3.metric("Lỗi rò rỉ dữ liệu (mart)", str(one_step["mart_dq19"].get("leakage_errors", "—")))
        else:
            b3.metric("Lỗi rò rỉ dữ liệu (mart)", "—")
        if multi_h:
            b4.metric("Độ trôi tham số SARIMA", fmt_num(multi_h.get("sarima_max_param_drift"), 4))
        else:
            b4.metric("Độ trôi tham số SARIMA", "—")

        if one_step:
            st.subheader("1. Kiểm định DQ19 — Pipeline 1-bước")
            mart_q = one_step.get("mart_dq19", {})
            sarima_q = one_step.get("sarima", {})
            xgb_q = one_step.get("xgboost", {})
            chal_q = one_step.get("challengers", {}).get("models", {})

            summary_rows = [
                {"Hạng mục": "Mart DQ19", "Trạng thái": mart_q.get("status", "—"), "Chi tiết": f"{mart_q.get('rows', '—')} dòng (train={mart_q.get('train_rows', '—')}, test={mart_q.get('test_rows', '—')}), leakage={mart_q.get('leakage_errors', '—')}"},
                {"Hạng mục": "SARIMA", "Trạng thái": sarima_q.get("status", "—"), "Chi tiết": f"order={sarima_q.get('best_order')}, drift={sarima_q.get('max_param_drift_refit_false')}, cf_before={sarima_q.get('counterfactual_diff_before_or_at_perturb')}, cf_after={sarima_q.get('counterfactual_diff_after_perturb')}"},
                {"Hạng mục": "XGBoost", "Trạng thái": xgb_q.get("status", "—"), "Chi tiết": f"train_max={xgb_q.get('train_max_usd_t')}, số folds TSCV={len(xgb_q.get('tscv_folds', []))}"},
            ]
            for m_name, m_info in chal_q.items():
                summary_rows.append(
                    {
                        "Hạng mục": f"Challenger: {m_name}",
                        "Trạng thái": one_step.get("challengers", {}).get("status", "—"),
                        "Chi tiết": f"order={m_info.get('best_order')}, drift={m_info.get('max_param_drift_refit_false')}, cf_before={m_info.get('counterfactual_diff_before_or_at_perturb')}, cf_after={m_info.get('counterfactual_diff_after_perturb')}",
                    }
                )
            st.dataframe(pd.DataFrame(summary_rows), use_container_width=True, hide_index=True)

            folds = xgb_q.get("tscv_folds", [])
            if folds:
                fold_df = pd.DataFrame(
                    [
                        {
                            "Fold": f["fold"],
                            "Train": f"{f['train_range'][0]} → {f['train_range'][1]}",
                            "Validation": f"{f['val_range'][0]} → {f['val_range'][1]}",
                        }
                        for f in folds
                    ]
                )
                st.caption("Thiết lập 5-Fold Time Series Cross-Validation (Expanding Window)")
                st.dataframe(fold_df, use_container_width=True, hide_index=True)
                render_download_csv(fold_df, "dq19_tscv_folds.csv", key="dl_dq19_folds")

        if multi_h:
            st.subheader("2. Kiểm định DQ19 — Đa bước (Gap-CV & Counterfactual)")
            gap_rows = [
                {
                    "Horizon": hk,
                    "Gap (tháng)": info.get("gap"),
                    "Train rows": info.get("train_rows"),
                    "Không rò rỉ": "PASS" if info.get("leakage_free") else "FAIL",
                }
                for hk, info in multi_h.get("gap_cv_checks", {}).items()
            ]
            if gap_rows:
                st.caption("Kiểm tra Gap-CV (khoảng đệm chống rò rỉ mục tiêu)")
                st.dataframe(pd.DataFrame(gap_rows), use_container_width=True, hide_index=True)

            cf_rows = []
            for hk, info in multi_h.get("counterfactual_checks", {}).items():
                cf_rows.append(
                    {
                        "Chiến lược": "Direct",
                        "Horizon": hk,
                        "XGB diff trước": info.get("xgb_competitor_diff_before"),
                        "XGB diff sau": info.get("xgb_competitor_diff_after"),
                        "SARIMAX diff trước": info.get("sarimax_exog_diff_before"),
                        "SARIMAX diff sau": info.get("sarimax_exog_diff_after"),
                    }
                )
            for hk, info in multi_h.get("recursive_checks", {}).get("counterfactual_checks", {}).items():
                cf_rows.append(
                    {
                        "Chiến lược": "Recursive",
                        "Horizon": hk,
                        "XGB diff trước": info.get("xgb_competitor_diff_before"),
                        "XGB diff sau": info.get("xgb_competitor_diff_after"),
                        "SARIMAX diff trước": info.get("sarimax_exog_diff_before"),
                        "SARIMAX diff sau": info.get("sarimax_exog_diff_after"),
                    }
                )
            if cf_rows:
                cf_df = pd.DataFrame(cf_rows)
                st.caption("Kiểm định phản thực (Counterfactual Perturbation — kỳ vọng diff trước = 0.0)")
                st.dataframe(cf_df, use_container_width=True, hide_index=True)
                render_download_csv(cf_df, "dq19_counterfactual_checks.csv", key="dl_dq19_cf")
