"""Tạo bộ bằng chứng thống kê và kiểm chứng thực nghiệm cho lựa chọn biến (Proof Generator)."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import warnings

import numpy as np
import pandas as pd
from scipy.stats import pearsonr, spearmanr
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler
from statsmodels.stats.outliers_influence import variance_inflation_factor
from statsmodels.tsa.statespace.sarimax import SARIMAX
from statsmodels.tsa.stattools import grangercausalitytests

ROOT = Path(__file__).resolve().parents[2]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from forecasting.challenger_models import SARIMAX_EXOG_ORDERS
from forecasting.mart import TRAIN_END
from forecasting.metrics import compute_error_metrics
from forecasting.multi_horizon import _sarimax_frozen_forecast, build_horizon_dataset
from forecasting.xgboost_model import BASE_FEATURES, COMPETITOR_EXTRA_FEATURES, COMPETITOR_FEATURES

DEFAULT_RAW_CSV = ROOT / "exports" / "forecast" / "gold_prices_monthly.csv"
DEFAULT_MART_CSV = ROOT / "exports" / "forecast" / "forecasting_mart.csv"
DEFAULT_MH_METRICS = ROOT / "exports" / "forecast" / "multi_horizon" / "multi_horizon_metrics.csv"
DEFAULT_OUT_DIR = ROOT / "exports" / "forecast" / "feature_proofs"


def compute_correlations(mart_df: pd.DataFrame, horizons: tuple[int, ...] = (1, 3, 6)) -> pd.DataFrame:
    rows = []
    for h in horizons:
        h_df = build_horizon_dataset(mart_df, h)
        tr = h_df[h_df["split"] == "train"].reset_index(drop=True)
        for feat in COMPETITOR_FEATURES:
            sub_d = tr[[feat, "target_delta_h"]].dropna()
            r_d, p_d = pearsonr(sub_d[feat], sub_d["target_delta_h"])
            rho_d, ps_d = spearmanr(sub_d[feat], sub_d["target_delta_h"])
            sub_y = tr[[feat, "y"]].dropna()
            r_y, p_y = pearsonr(sub_y[feat], sub_y["y"])
            rows.append({
                "horizon": int(h),
                "feature": feat,
                "feature_group": "competitor" if feat in COMPETITOR_EXTRA_FEATURES else "base",
                "n_train_non_null": len(sub_d),
                "pearson_r_vs_delta": round(float(r_d), 4),
                "pearson_p_vs_delta": round(float(p_d), 6),
                "spearman_rho_vs_delta": round(float(rho_d), 4),
                "spearman_p_vs_delta": round(float(ps_d), 6),
                "pearson_r_vs_level_y": round(float(r_y), 4),
                "pearson_p_vs_level_y": round(float(p_y), 6),
            })
    return pd.DataFrame(rows)


def compute_granger_tests(raw_df: pd.DataFrame, maxlag: int = 6) -> pd.DataFrame:
    df = raw_df.sort_values("month_key").copy()
    tr = df[(df["month_key"] >= 201001) & (df["month_key"] <= TRAIN_END)].reset_index(drop=True)
    y_diff = np.log(tr["wb_vn5_usd_t"].astype(float)).diff()

    candidates = [
        ("usda_thai5_usd_t", "thai5"),
        ("usda_pak5_usd_t", "pak5"),
        ("usda_india_parb5_usd_t", "india_parb"),
        ("wb_urea_usd_t", "urea"),
        ("wb_crude_oil_usd_bbl", "crude_oil"),
    ]
    rows = []
    for raw_col, short_name in candidates:
        x_diff = np.log(tr[raw_col].astype(float)).diff()
        pair = pd.DataFrame({"y": y_diff, "x": x_diff}).dropna().reset_index(drop=True)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            res = grangercausalitytests(pair[["y", "x"]], maxlag=maxlag)
        for lag in range(1, maxlag + 1):
            f_stat, p_val, _, _ = res[lag][0]["ssr_ftest"]
            rows.append({
                "predictor": short_name,
                "raw_column": raw_col,
                "lag": int(lag),
                "n_obs": len(pair),
                "f_stat": round(float(f_stat), 4),
                "p_value": round(float(p_val), 6),
                "significant_5pct": bool(p_val < 0.05),
                "significant_10pct": bool(p_val < 0.10),
            })
    return pd.DataFrame(rows)


def compute_vif_tables(mart_df: pd.DataFrame) -> pd.DataFrame:
    tr = mart_df[mart_df["split"] == "train"].reset_index(drop=True)
    subsets = [
        ("sarimax_exog_3", ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1"]),
        ("competitors_plus_costs_5", ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1", "urea_lag_1", "crude_oil_lag_1"]),
        ("full_20_features", list(COMPETITOR_FEATURES)),
    ]
    rows = []
    for subset_name, cols in subsets:
        imp = SimpleImputer(strategy="median").fit(tr[cols])
        X = imp.transform(tr[cols])
        X_std = StandardScaler().fit_transform(X)
        X_design = np.column_stack([np.ones(len(X_std)), X_std])
        for idx, col in enumerate(cols):
            vif_val = float(variance_inflation_factor(X_design, idx + 1))
            rows.append({
                "feature_set": subset_name,
                "n_features": len(cols),
                "feature": col,
                "vif": round(vif_val, 3) if np.isfinite(vif_val) else 999999.0,
                "high_collinearity_vif_gt_10": bool((not np.isfinite(vif_val)) or vif_val > 10.0),
            })
    return pd.DataFrame(rows)


def compute_sarimax_ablation(mart_df: pd.DataFrame, horizons: tuple[int, ...] = (1, 3, 6)) -> pd.DataFrame:
    variants = [
        ("sarima_univariate", []),
        ("sarimax_costs_only", ["urea_lag_1", "crude_oil_lag_1"]),
        ("sarimax_competitors_3", ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1"]),
        ("sarimax_comp_plus_costs_5", ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1", "urea_lag_1", "crude_oil_lag_1"]),
        ("sarimax_comp_plus_spreads_5", ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1", "spread_vn_thai_lag_1", "spread_vn_india_lag_1"]),
    ]
    rows = []
    for h in horizons:
        h_df = build_horizon_dataset(mart_df, h)
        train_mask = (h_df["split"] == "train").to_numpy()
        train_df = h_df[train_mask].reset_index(drop=True)
        test_df = h_df[~train_mask].reset_index(drop=True)
        y_all_log = np.log(h_df["y"].to_numpy(dtype=float))
        y_train_log = y_all_log[train_mask]
        test_positions = np.flatnonzero(~train_mask)

        for v_name, cols in variants:
            if cols:
                imp = SimpleImputer(strategy="median").fit(train_df[cols])
                sc = StandardScaler().fit(imp.transform(train_df[cols]))
                ex_all = sc.transform(imp.transform(h_df[cols]))
                ex_train = ex_all[train_mask]
            else:
                ex_all, ex_train = None, None

            best_res, best_order, best_aic = None, None, float("inf")
            for cand in SARIMAX_EXOG_ORDERS:
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    try:
                        res = SARIMAX(
                            y_train_log, exog=ex_train, order=tuple(cand),
                            enforce_stationarity=False, enforce_invertibility=False,
                        ).fit(disp=False, maxiter=200)
                        if res.mle_retvals.get("converged", True) and not caught and float(res.aic) < best_aic:
                            best_aic, best_order, best_res = float(res.aic), tuple(cand), res
                    except Exception:
                        continue
            if best_res is None:
                for cand in SARIMAX_EXOG_ORDERS:
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore")
                        try:
                            res = SARIMAX(
                                y_train_log, exog=ex_train, order=tuple(cand),
                                enforce_stationarity=False, enforce_invertibility=False,
                            ).fit(disp=False, maxiter=200)
                            if np.isfinite(res.aic) and float(res.aic) < best_aic:
                                best_aic, best_order, best_res = float(res.aic), tuple(cand), res
                        except Exception:
                            continue

            frozen_params = np.asarray(best_res.params, dtype=float).copy()
            preds = []
            for pos in test_positions:
                origin_pos = int(pos - h)
                p, _, _, _ = _sarimax_frozen_forecast(
                    y_prefix=y_all_log[: origin_pos + 1],
                    order=best_order,
                    seasonal_order=(0, 0, 0, 0),
                    frozen_params=frozen_params,
                    steps=h,
                    exog_prefix=None if ex_all is None else ex_all[: origin_pos + 1],
                    exog_future=None if ex_all is None else ex_all[origin_pos + 1 : pos + 1],
                )
                preds.append(p)

            sc_all = compute_error_metrics(test_df["y"].to_numpy(dtype=float), preds)
            mask_2023 = (test_df["month_key"] <= 202312).to_numpy()
            sc_2023 = compute_error_metrics(test_df.loc[mask_2023, "y"], np.asarray(preds)[mask_2023])
            rows.append({
                "horizon": int(h),
                "variant": v_name,
                "n_exog": len(cols),
                "exog_features": ",".join(cols) if cols else "(none)",
                "best_order": str(list(best_order)),
                "n_params": int(len(best_res.params)),
                "train_aic": round(float(best_res.aic), 2),
                "train_bic": round(float(best_res.bic), 2),
                "test_mae_2023_2025": round(sc_all["mae"], 4),
                "test_rmse_2023_2025": round(sc_all["rmse"], 4),
                "test_mape_2023_2025": round(sc_all["mape"], 4),
                "test_mae_2023": round(sc_2023["mae"], 4),
            })
    return pd.DataFrame(rows)


def compute_missingness_and_exclusions(raw_df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    df = raw_df.sort_values("month_key").copy()
    scopes = [
        ("warmup_2009", df[df["month_key"].between(200901, 200912)]),
        ("train_2010_2022", df[df["month_key"].between(201001, 202212)]),
        ("test_2023_2025", df[df["month_key"].between(202301, 202512)]),
        ("india_ban_202307_202408", df[df["month_key"].between(202307, 202408)]),
        ("all_2010_2025", df[df["month_key"].between(201001, 202512)]),
    ]
    price_cols = [
        "wb_vn5_usd_t",
        "wb_urea_usd_t",
        "wb_crude_oil_usd_bbl",
        "usda_vn5_usd_t",
        "usda_thai5_usd_t",
        "usda_india_broken5_usd_t",
        "usda_india_parb5_usd_t",
        "usda_pak5_usd_t",
    ]
    rows = []
    for col in price_cols:
        row: dict[str, object] = {"raw_column": col}
        for s_name, sub in scopes:
            n_miss = int(sub[col].isna().sum())
            pct = round(float(n_miss / len(sub) * 100.0), 2) if len(sub) else 0.0
            row[f"{s_name}_missing_n"] = n_miss
            row[f"{s_name}_missing_pct"] = pct
        rows.append(row)

    sub_vn = df[df["month_key"].between(201001, 202512)][["wb_vn5_usd_t", "usda_vn5_usd_t"]].dropna()
    r_vn, _ = pearsonr(sub_vn["wb_vn5_usd_t"], sub_vn["usda_vn5_usd_t"])
    mae_vn = float(np.mean(np.abs(sub_vn["wb_vn5_usd_t"] - sub_vn["usda_vn5_usd_t"])))
    vn_diff_summary = {
        "n_months_2010_2025": len(sub_vn),
        "pearson_r_wb_vs_usda_vn5": round(float(r_vn), 6),
        "mean_abs_diff_usd_t": round(mae_vn, 4),
    }
    return pd.DataFrame(rows), vn_diff_summary


def compute_seasonal_profile_train(mart_df: pd.DataFrame) -> list[dict]:
    tr = mart_df[mart_df["split"] == "train"].copy()
    grp = tr.groupby("month_of_year", as_index=False).agg(
        n_years=("y", "count"),
        mean_y=("y", "mean"),
        mean_target_delta=("target_delta", "mean"),
        std_target_delta=("target_delta", "std"),
    )
    return [
        {
            "month_of_year": int(r["month_of_year"]),
            "n_years": int(r["n_years"]),
            "mean_y_usd_t": round(float(r["mean_y"]), 2),
            "mean_delta_usd_t": round(float(r["mean_target_delta"]), 2),
            "std_delta_usd_t": round(float(r["std_target_delta"]), 2),
        }
        for _, r in grp.iterrows()
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-csv", type=Path, default=DEFAULT_RAW_CSV)
    parser.add_argument("--mart-csv", type=Path, default=DEFAULT_MART_CSV)
    parser.add_argument("--mh-metrics-csv", type=Path, default=DEFAULT_MH_METRICS)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = parser.parse_args(argv)

    raw_df = pd.read_csv(args.raw_csv)
    mart_df = pd.read_csv(args.mart_csv)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    corr_df = compute_correlations(mart_df)
    granger_df = compute_granger_tests(raw_df)
    vif_df = compute_vif_tables(mart_df)
    ablation_df = compute_sarimax_ablation(mart_df)
    missing_df, vn_diff = compute_missingness_and_exclusions(raw_df)
    seasonal_profile = compute_seasonal_profile_train(mart_df)

    corr_df.to_csv(out_dir / "feature_correlations_train.csv", index=False)
    granger_df.to_csv(out_dir / "granger_causality_train.csv", index=False)
    vif_df.to_csv(out_dir / "multicollinearity_vif_train.csv", index=False)
    ablation_df.to_csv(out_dir / "sarimax_feature_ablation.csv", index=False)
    missing_df.to_csv(out_dir / "missingness_and_exclusion_proof.csv", index=False)

    mh_ablation = []
    if args.mh_metrics_csv.is_file():
        m_df = pd.read_csv(args.mh_metrics_csv)
        sub = m_df[(m_df["eval_period"] == "2023-2025") & (m_df["horizon"].isin([1, 3, 6]))]
        mh_ablation = sub.to_dict("records")

    summary = {
        "wb_vs_usda_vn5_redundancy": vn_diff,
        "seasonal_profile_train_2010_2022": seasonal_profile,
        "granger_significant_lags": granger_df[granger_df["significant_5pct"]].to_dict("records"),
        "vif_sarimax_exog_3": vif_df[vif_df["feature_set"] == "sarimax_exog_3"].to_dict("records"),
        "vif_full_20_high_collinearity_count": int(
            vif_df[vif_df["feature_set"] == "full_20_features"]["high_collinearity_vif_gt_10"].sum()
        ),
        "sarimax_ablation": ablation_df.to_dict("records"),
        "multi_horizon_2023_2025_h1_h3_h6": mh_ablation,
    }
    (out_dir / "feature_selection_proofs.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(f"GENERATED FEATURE PROOFS -> {out_dir}")
    print(ablation_df.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
