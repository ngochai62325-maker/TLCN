"""Thực nghiệm đánh giá độ ổn định đa hạt giống (Multi-seed) cho 5 mô hình dự báo giá gạo."""
from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor
import json
from pathlib import Path

import numpy as np
import pandas as pd

from forecasting.metrics import EVAL_PERIODS
from forecasting.multi_horizon import (
    ALL_MODELS,
    DEFAULT_HORIZONS,
    _run_naive_multi_horizon,
    _run_sarima_multi_horizon,
    _run_sarimax_exog_multi_horizon,
    _run_sarimax_exog_recursive_multi_horizon,
    _run_xgb_multi_horizon,
    _run_xgb_recursive_multi_horizon,
    evaluate_multi_horizon,
)

DEFAULT_SEEDS: tuple[int, ...] = (42, 7, 13, 21, 99)
REQUIRED_ANCHOR_SEED = 42
STOCHASTIC_MODELS: tuple[str, ...] = ("xgb_base", "xgb_competitor")
DETERMINISTIC_MODELS: tuple[str, ...] = ("naive", "sarima", "sarimax_exog")
MODEL_ORDER = {name: idx for idx, name in enumerate(ALL_MODELS)}
PERIOD_ORDER = {label: idx for idx, (label, _, _) in enumerate(EVAL_PERIODS)}

METRICS_1STEP = ("mae", "rmse", "mape")
METRICS_MH = ("mae", "rmse", "mape", "smape", "mase_vs_naive_h")


def validate_seeds(seeds) -> tuple[int, ...]:
    """Chuẩn hóa và kiểm tra danh sách seed (tối thiểu 2 seed duy nhất và bắt buộc có seed 42)."""
    parsed = tuple(int(s) for s in seeds)
    if len(parsed) < 2:
        raise ValueError(f"Cần tối thiểu 2 random seed khác nhau, nhận được: {parsed}")
    if len(set(parsed)) != len(parsed):
        raise ValueError(f"Danh sách seed bị trùng lặp: {parsed}")
    if REQUIRED_ANCHOR_SEED not in parsed:
        raise ValueError(f"Danh sách seed bắt buộc phải chứa seed mặc định {REQUIRED_ANCHOR_SEED}: {parsed}")
    return parsed


def _run_xgb_seed_worker(task: tuple) -> dict:
    """Worker cấp module (tương thích spawn trên Windows) chạy full tuning + fit cho 1 seed XGBoost."""
    seed, mart_df, raw_df, horizons, n_splits, param_grid = task
    seed_int = int(seed)

    # n_perm_repeats=1 để tránh lỗi n_repeats=0 của sklearn nhưng giảm tối đa thời gian không cần thiết
    xgb_direct_frames, _, _, xgb_tuning = _run_xgb_multi_horizon(
        mart_df=mart_df,
        raw_df=raw_df,
        horizons=horizons,
        param_grid=param_grid,
        n_splits=n_splits,
        n_perm_repeats=1,
        random_state=seed_int,
    )

    h1_tuning = xgb_tuning
    if 1 not in horizons:
        _, _, _, h1_tuning = _run_xgb_multi_horizon(
            mart_df=mart_df,
            raw_df=raw_df,
            horizons=(1,),
            param_grid=param_grid,
            n_splits=n_splits,
            n_perm_repeats=1,
            random_state=seed_int,
        )

    xgb_rec_frames, _ = _run_xgb_recursive_multi_horizon(
        mart_df=mart_df,
        raw_df=raw_df,
        horizons=horizons,
        h1_tuning_summary=h1_tuning,
        random_state=seed_int,
    )

    return {
        "seed": seed_int,
        "direct_pred_df": pd.concat(xgb_direct_frames, ignore_index=True),
        "recursive_pred_df": pd.concat(xgb_rec_frames, ignore_index=True),
        "tuning": xgb_tuning,
    }


def _aggregate_seed_metrics(
    runs_df: pd.DataFrame,
    group_cols: list[str],
    metric_cols: tuple[str, ...],
    anchor_seed: int = REQUIRED_ANCHOR_SEED,
) -> pd.DataFrame:
    """Tổng hợp Mean, Std (ddof=1), Min, Max, CV (%) và giá trị seed chuẩn (42)."""
    rows: list[dict] = []
    for keys, grp in runs_df.groupby(group_cols, sort=False):
        if not isinstance(keys, tuple):
            keys = (keys,)
        row = dict(zip(group_cols, keys))
        model_name = str(row["model_name"])
        is_stochastic = model_name in STOCHASTIC_MODELS
        row["n_seeds"] = int(grp["seed"].nunique())
        row["is_stochastic"] = bool(is_stochastic)
        row["n_months"] = int(grp["n_months"].iloc[0])

        anchor_rows = grp[grp["seed"] == anchor_seed]
        for m in metric_cols:
            vals = grp[m].to_numpy(dtype=float)
            mean_val = float(np.mean(vals))
            std_val = float(np.std(vals, ddof=1)) if is_stochastic and vals.size > 1 else 0.0
            cv_pct = (std_val / abs(mean_val) * 100.0) if (is_stochastic and abs(mean_val) > 0) else 0.0
            seed42_val = float(anchor_rows[m].iloc[0]) if not anchor_rows.empty else float("nan")

            row[f"{m}_mean"] = round(mean_val, 4)
            row[f"{m}_std"] = round(std_val, 4)
            row[f"{m}_min"] = round(float(np.min(vals)), 4)
            row[f"{m}_max"] = round(float(np.max(vals)), 4)
            row[f"{m}_cv_pct"] = round(cv_pct, 4)
            row[f"{m}_seed42"] = round(seed42_val, 4)
        rows.append(row)

    out = pd.DataFrame(rows)
    out["_p_rank"] = out["eval_period"].map(PERIOD_ORDER).fillna(99)
    out["_m_rank"] = out["model_name"].map(MODEL_ORDER).fillna(99)
    sort_cols = [c for c in ("strategy", "horizon") if c in out.columns] + ["_p_rank", "_m_rank"]
    return out.sort_values(sort_cols).drop(columns=["_p_rank", "_m_rank"]).reset_index(drop=True)


def _check_regression_frame(
    seed42_df: pd.DataFrame,
    baseline_df: pd.DataFrame,
    key_cols: list[str],
    metric_cols: tuple[str, ...],
    label: str,
    atol: float = 1e-4,
) -> dict:
    """Đối chiếu hồi quy kết quả seed=42 với bảng baseline hiện hành."""
    merged = seed42_df.merge(
        baseline_df,
        on=key_cols,
        how="inner",
        suffixes=("_ms", "_base"),
    )
    if merged.empty:
        return {"status": "SKIPPED", "label": label, "n_compared": 0, "max_diff": 0.0}

    max_diff = 0.0
    worst_detail = None
    for m in metric_cols:
        diffs = np.abs(merged[f"{m}_ms"].to_numpy(dtype=float) - merged[f"{m}_base"].to_numpy(dtype=float))
        cur_max = float(np.max(diffs))
        if cur_max > max_diff:
            max_diff = cur_max
            i_bad = int(np.argmax(diffs))
            worst_row = {k: merged.iloc[i_bad][k] for k in key_cols}
            worst_detail = {"metric": m, "key": worst_row, "multi_seed": float(merged.iloc[i_bad][f"{m}_ms"]), "baseline": float(merged.iloc[i_bad][f"{m}_base"])}

    if max_diff > atol:
        raise AssertionError(f"Seed 42 regression FAILED on {label}: max_diff={max_diff:.6f} > {atol} ({worst_detail})")

    return {
        "status": "PASS",
        "label": label,
        "n_compared": int(len(merged)),
        "max_diff": round(max_diff, 8),
        "atol": atol,
    }


def _summarize_hyperparams(seed_results: list[dict], horizons: tuple[int, ...]) -> dict:
    """Thống kê độ ổn định siêu tham số tối ưu và cv_rmse của XGBoost qua các seed."""
    summary: dict[str, dict] = {}
    for model_name in STOCHASTIC_MODELS:
        model_info: dict[str, dict] = {}
        for h in horizons:
            h_key = f"h{h}"
            cv_rmses: list[float] = []
            params_by_seed: dict[str, dict] = {}
            unique_param_keys: set[str] = set()
            for res in sorted(seed_results, key=lambda r: r["seed"]):
                entry = res["tuning"][model_name][h_key]
                cv_rmses.append(float(entry["cv_rmse"]))
                params = entry["best_params"]
                params_by_seed[str(res["seed"])] = params
                unique_param_keys.add(json.dumps(params, sort_keys=True))

            mean_cv = float(np.mean(cv_rmses))
            std_cv = float(np.std(cv_rmses, ddof=1)) if len(cv_rmses) > 1 else 0.0
            model_info[h_key] = {
                "cv_rmse_mean": round(mean_cv, 4),
                "cv_rmse_std": round(std_cv, 4),
                "cv_rmse_min": round(float(np.min(cv_rmses)), 4),
                "cv_rmse_max": round(float(np.max(cv_rmses)), 4),
                "n_unique_best_params": len(unique_param_keys),
                "params_by_seed": params_by_seed,
            }
        summary[model_name] = model_info
    return summary


def _summarize_rankings(runs_1step_df: pd.DataFrame, runs_mh_df: pd.DataFrame) -> dict:
    """Kiểm tra tính nhất quán của thứ hạng mô hình (theo MAE) qua tất cả các seed."""
    checks: dict[str, dict] = {}

    def _eval_slice(name: str, sub: pd.DataFrame) -> None:
        if sub.empty:
            return
        rankings_by_seed: dict[str, list[str]] = {}
        winners: list[str] = []
        unique_orders: set[tuple[str, ...]] = set()
        for seed, grp in sub.groupby("seed"):
            ordered = tuple(grp.sort_values(["mae", "rmse"])["model_name"].tolist())
            rankings_by_seed[str(int(seed))] = list(ordered)
            winners.append(ordered[0])
            unique_orders.add(ordered)
        checks[name] = {
            "winner_counts": pd.Series(winners).value_counts().to_dict(),
            "winner_consistent_all_seeds": len(set(winners)) == 1,
            "n_unique_full_rankings": len(unique_orders),
            "rankings_by_seed": rankings_by_seed,
        }

    for period in ("2023-2025", "2023", "2024-2025"):
        _eval_slice(f"1step_{period}", runs_1step_df[runs_1step_df["eval_period"] == period])

    for strat in ("direct", "recursive"):
        sub_h6 = runs_mh_df[
            (runs_mh_df["strategy"] == strat)
            & (runs_mh_df["horizon"] == 6)
            & (runs_mh_df["eval_period"] == "2023-2025")
        ]
        _eval_slice(f"{strat}_h6_2023-2025", sub_h6)

    return checks


def run_multi_seed_pipeline(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    seeds: tuple[int, ...] | list[int] = DEFAULT_SEEDS,
    horizons: tuple[int, ...] | list[int] = DEFAULT_HORIZONS,
    n_splits: int = 5,
    param_grid: dict | None = None,
    max_workers: int = 5,
    baseline_dir: str | Path | None = None,
) -> dict:
    """Chạy thực nghiệm đa hạt giống cho cả 1 bước và đa bước Direct/Recursive (h = 1..6)."""
    valid_seeds = validate_seeds(seeds)
    hs = tuple(sorted(set(int(h) for h in horizons)))

    # 1. Chạy các mô hình tất định đúng 1 lần (bất biến theo random seed)
    naive_frames, _ = _run_naive_multi_horizon(mart_df, raw_df, hs)
    sarima_frames, _, _ = _run_sarima_multi_horizon(mart_df, hs, use_log=True)
    sx_direct_frames, _, _, _ = _run_sarimax_exog_multi_horizon(mart_df, raw_df, hs)
    sx_rec_frames, _, _ = _run_sarimax_exog_recursive_multi_horizon(mart_df, raw_df, hs)

    det_direct_df = pd.concat([*naive_frames, *sarima_frames, *sx_direct_frames], ignore_index=True)
    det_rec_df = pd.concat([*naive_frames, *sarima_frames, *sx_rec_frames], ignore_index=True)

    # 2. Chạy song song (hoặc tuần tự khi max_workers <= 1) các seed XGBoost
    tasks = [(int(s), mart_df, raw_df, hs, int(n_splits), param_grid) for s in valid_seeds]
    if max_workers > 1 and len(tasks) > 1:
        with ProcessPoolExecutor(max_workers=min(int(max_workers), len(tasks))) as pool:
            seed_results = list(pool.map(_run_xgb_seed_worker, tasks))
    else:
        seed_results = [_run_xgb_seed_worker(t) for t in tasks]

    # 3. Đánh giá metric từng seed cho cả Direct và Recursive
    mh_run_frames: list[pd.DataFrame] = []
    for res in seed_results:
        seed_val = int(res["seed"])
        for strat, det_df, xgb_df in (
            ("direct", det_direct_df, res["direct_pred_df"]),
            ("recursive", det_rec_df, res["recursive_pred_df"]),
        ):
            combined = pd.concat([det_df, xgb_df], ignore_index=True)
            m_df = evaluate_multi_horizon(combined)
            m_df.insert(0, "strategy", strat)
            m_df.insert(0, "seed", seed_val)
            mh_run_frames.append(m_df)

    runs_mh_df = pd.concat(mh_run_frames, ignore_index=True)
    runs_mh_df["_p_rank"] = runs_mh_df["eval_period"].map(PERIOD_ORDER).fillna(99)
    runs_mh_df["_m_rank"] = runs_mh_df["model_name"].map(MODEL_ORDER).fillna(99)
    runs_mh_df = (
        runs_mh_df.sort_values(["seed", "strategy", "horizon", "_p_rank", "_m_rank"])
        .drop(columns=["_p_rank", "_m_rank"])
        .reset_index(drop=True)
    )

    if 1 in hs:
        runs_1step_df = (
            runs_mh_df[(runs_mh_df["strategy"] == "direct") & (runs_mh_df["horizon"] == 1)][
                ["seed", "model_name", "eval_period", "n_months", "mae", "rmse", "mape"]
            ]
            .reset_index(drop=True)
        )
    else:
        runs_1step_df = pd.DataFrame(columns=["seed", "model_name", "eval_period", "n_months", "mae", "rmse", "mape"])

    summary_1step_df = (
        _aggregate_seed_metrics(runs_1step_df, ["eval_period", "model_name"], METRICS_1STEP)
        if not runs_1step_df.empty
        else pd.DataFrame()
    )
    summary_mh_df = _aggregate_seed_metrics(
        runs_mh_df, ["strategy", "horizon", "eval_period", "model_name"], METRICS_MH
    )

    # 4. Đối chiếu hồi quy seed 42 với baseline đã lưu (nếu có)
    regression_checks: list[dict] = []
    if baseline_dir is not None:
        base_path = Path(baseline_dir)
        f1_path = base_path / "forecast_metrics.csv"
        if f1_path.is_file() and not runs_1step_df.empty:
            s42_1step = runs_1step_df[runs_1step_df["seed"] == REQUIRED_ANCHOR_SEED]
            regression_checks.append(
                _check_regression_frame(
                    s42_1step,
                    pd.read_csv(f1_path),
                    ["model_name", "eval_period"],
                    METRICS_1STEP,
                    "1step_forecast_metrics",
                )
            )
        mh_dir_path = base_path / "multi_horizon" / "multi_horizon_metrics.csv"
        if mh_dir_path.is_file():
            s42_dir = runs_mh_df[(runs_mh_df["seed"] == REQUIRED_ANCHOR_SEED) & (runs_mh_df["strategy"] == "direct")]
            regression_checks.append(
                _check_regression_frame(
                    s42_dir,
                    pd.read_csv(mh_dir_path),
                    ["horizon", "model_name", "eval_period"],
                    ("mae", "rmse", "mape", "mase_vs_naive_h"),
                    "multi_horizon_direct_metrics",
                )
            )
        mh_rec_path = base_path / "multi_horizon" / "multi_horizon_recursive_metrics.csv"
        if mh_rec_path.is_file():
            s42_rec = runs_mh_df[(runs_mh_df["seed"] == REQUIRED_ANCHOR_SEED) & (runs_mh_df["strategy"] == "recursive")]
            regression_checks.append(
                _check_regression_frame(
                    s42_rec,
                    pd.read_csv(mh_rec_path),
                    ["horizon", "model_name", "eval_period"],
                    ("mae", "rmse", "mape", "mase_vs_naive_h"),
                    "multi_horizon_recursive_metrics",
                )
            )

    all_passed = all(c["status"] in ("PASS", "SKIPPED") for c in regression_checks)
    reg_status = "PASS" if (regression_checks and all_passed and any(c["status"] == "PASS" for c in regression_checks)) else "SKIPPED"
    max_reg_diff = max((float(c["max_diff"]) for c in regression_checks), default=0.0)

    report = {
        "seeds": list(valid_seeds),
        "anchor_seed": REQUIRED_ANCHOR_SEED,
        "horizons": list(hs),
        "n_splits": int(n_splits),
        "std_ddof": 1,
        "stochastic_models": list(STOCHASTIC_MODELS),
        "deterministic_models": list(DETERMINISTIC_MODELS),
        "baseline_regression_status": reg_status,
        "baseline_regression_max_diff": round(max_reg_diff, 8),
        "baseline_regression_checks": regression_checks,
        "hyperparameter_stability": _summarize_hyperparams(seed_results, hs),
        "ranking_stability": _summarize_rankings(runs_1step_df, runs_mh_df),
    }

    return {
        "runs_1step_df": runs_1step_df,
        "summary_1step_df": summary_1step_df,
        "runs_mh_df": runs_mh_df,
        "summary_mh_df": summary_mh_df,
        "report": report,
    }
