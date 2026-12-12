"""CLI tổng hợp dự báo 5 mô hình, xuất bảng kết quả và vẽ biểu đồ so sánh."""
import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from forecasting.summary import (  # noqa: E402
    ALL_MODELS,
    load_and_merge_predictions,
    plot_actual_vs_predicted,
    plot_actual_vs_predicted_by_period,
    plot_metrics_and_importance,
    plot_metrics_by_period,
    plot_wb_vs_usda_zoom,
)

MART_CSV = ROOT / "exports" / "forecast" / "forecasting_mart.csv"
MODELS_DIR = ROOT / "exports" / "forecast" / "models"
OUT_DIR = ROOT / "exports" / "forecast"
GOLD_CSV = ROOT / "exports" / "forecast" / "gold_prices_monthly.csv"
FI_CSV = MODELS_DIR / "xgb_feature_importance.csv"


def run_summary(
    mart_csv=MART_CSV,
    models_dir=MODELS_DIR,
    out_dir=OUT_DIR,
    fig_dir=None,
    require_all=False,
    gold_csv=None,
    fi_csv=None,
):
    import matplotlib.pyplot as plt
    import pandas as pd
    from forecasting.metrics import evaluate_predictions

    plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False})
    out_dir = Path(out_dir)
    fig_dir = Path(fig_dir) if fig_dir is not None else out_dir / "summary"

    mart_df = pd.read_csv(mart_csv)
    pred_df = load_and_merge_predictions(mart_df, models_dir=models_dir, require_all=require_all)
    metrics_df = evaluate_predictions(pred_df)

    out_dir.mkdir(parents=True, exist_ok=True)
    fig_dir.mkdir(parents=True, exist_ok=True)
    pred_df.to_csv(out_dir / "forecast_predictions.csv", index=False)
    metrics_df.to_csv(out_dir / "forecast_metrics.csv", index=False)

    figs = [
        plot_actual_vs_predicted(pred_df, fig_dir / "fig1_actual_vs_predicted_2023_2025.png"),
        plot_actual_vs_predicted_by_period(pred_df, fig_dir / "fig2_actual_vs_predicted_by_period.png"),
        plot_metrics_by_period(metrics_df, fig_dir / "fig3_metrics_by_period.png"),
    ]
    gold_path = Path(gold_csv) if gold_csv is not None else Path(mart_csv).parent / "gold_prices_monthly.csv"
    if gold_path.is_file():
        figs.append(plot_wb_vs_usda_zoom(pd.read_csv(gold_path), fig_dir / "fig0_wb_vs_usda_2010_2025_zoom.png"))
    fi_path = Path(fi_csv) if fi_csv is not None else Path(models_dir) / "xgb_feature_importance.csv"
    if fi_path.is_file():
        figs.append(plot_metrics_and_importance(metrics_df, pd.read_csv(fi_path), fig_dir / "fig4_metrics_and_feature_importance.png"))
    for fig in figs:
        plt.close(fig)
    return pred_df, metrics_df


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mart-csv", type=Path, default=MART_CSV)
    parser.add_argument("--models-dir", type=Path, default=MODELS_DIR)
    parser.add_argument("--output-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--fig-dir", type=Path, default=None)
    parser.add_argument("--require-all", action="store_true")
    args = parser.parse_args(argv)

    pred_df, metrics_df = run_summary(
        mart_csv=args.mart_csv, models_dir=args.models_dir, out_dir=args.output_dir,
        fig_dir=args.fig_dir, require_all=args.require_all,
    )
    print(f"Models merged: {pred_df['model_name'].drop_duplicates().tolist()} ({len(pred_df)} rows)")
    print(metrics_df.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
