"""Build visual proof charts and a standalone interactive HTML presentation.

Generates two analytical proof charts from the verified feature-proof and
multi-horizon CSV artifacts, embeds all 13 forecast/EDA/proof PNG figures as
base64 data URIs, and outputs a dual-mode (scroll report + slide deck) HTML
document with Vietnamese talking points ("ý dẫn") at:

    docs/forecasting/FEATURE_SELECTION_PRESENTATION.html
"""

from __future__ import annotations

import base64
import html
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
EXPORT_DIR = ROOT / "exports" / "forecast"
PROOFS_DIR = EXPORT_DIR / "feature_proofs"
MULTI_DIR = EXPORT_DIR / "multi_horizon"
DOCS_DIR = ROOT / "docs" / "forecasting"
OUTPUT_HTML = DOCS_DIR / "FEATURE_SELECTION_PRESENTATION.html"

PALETTE = {
    "teal": "#0f766e",
    "gold": "#b45309",
    "blue": "#1d4ed8",
    "rose": "#be123c",
    "slate": "#64748b",
    "ink": "#0f172a",
    "grid": "#e2e8f0",
    "bg": "#ffffff",
}


def _configure_matplotlib() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.titlesize": 11.5,
            "axes.titleweight": "bold",
            "axes.labelsize": 10,
            "axes.edgecolor": "#cbd5e1",
            "axes.linewidth": 0.8,
            "xtick.color": "#334155",
            "ytick.color": "#334155",
            "figure.facecolor": PALETTE["bg"],
            "axes.facecolor": PALETTE["bg"],
            "savefig.dpi": 160,
            "savefig.bbox": "tight",
        }
    )


def generate_granger_vif_chart(
    granger_df: pd.DataFrame, vif_df: pd.DataFrame, out_path: Path
) -> Path:
    """Create 2-panel proof chart: Granger causality p-values & VIF comparison."""
    _configure_matplotlib()
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.6, 5.4), gridspec_kw={"width_ratios": [1.15, 1.0]})

    # Panel A: Granger causality p-values across lags 1..6
    series_meta = [
        ("pak5", "Pakistan 5% (pak5) — 6/6 lag < 0.05", PALETTE["teal"], "o", "-", 2.4),
        ("thai5", "Thái Lan 5% (thai5) — 5/6 lag < 0.05", PALETTE["blue"], "s", "-", 2.2),
        ("india_parb", "Ấn Độ đồ 5% (india_parb)", PALETTE["gold"], "^", "--", 1.8),
        ("urea", "Phân đạm Urê (urea)", PALETTE["rose"], "D", ":", 1.6),
        ("crude_oil", "Dầu thô (crude_oil)", PALETTE["slate"], "v", ":", 1.6),
    ]
    for predictor, label, color, marker, ls, lw in series_meta:
        sub = granger_df[granger_df["predictor"] == predictor].sort_values("lag")
        ax1.plot(
            sub["lag"],
            sub["p_value"],
            label=label,
            color=color,
            marker=marker,
            linestyle=ls,
            linewidth=lw,
            markersize=6,
        )

    ax1.axhline(0.05, color=PALETTE["rose"], linestyle="--", linewidth=1.4, label="Ngưỡng ý nghĩa p = 0.05")
    ax1.axhspan(0, 0.05, color=PALETTE["teal"], alpha=0.10)
    ax1.text(
        1.05,
        0.075,
        "Dưới vạch đỏ (p < 0.05): Có nhân quả Granger",
        fontsize=8.3,
        color=PALETTE["teal"],
        fontweight="bold",
        bbox={"boxstyle": "round,pad=0.22", "fc": "#f0fdfa", "ec": "#99f6e4", "lw": 0.8},
    )
    ax1.set_title("(A) Kiểm định Nhân quả Granger trên Train (2010–2022)")
    ax1.set_xlabel("Độ trễ kiểm định (lag, tháng)")
    ax1.set_ylabel("p-value (F-test)")
    ax1.set_xticks([1, 2, 3, 4, 5, 6])
    ax1.set_ylim(-0.03, 1.28)
    ax1.grid(True, linestyle="--", alpha=0.5, color=PALETTE["grid"])
    ax1.legend(loc="upper left", ncol=2, fontsize=7.9, frameon=True, framealpha=0.96)

    # Panel B: VIF comparison (sarimax_exog_3 vs top collinear features of full_20_features)
    exog3 = vif_df[vif_df["feature_set"] == "sarimax_exog_3"].copy()
    full20 = vif_df[vif_df["feature_set"] == "full_20_features"].copy()

    # Select representative top collinear rows from full_20_features
    pick_full = [
        "spread_vn_thai_lag_1",
        "y_lag_1",
        "y_roll_mean_3",
        "thai5_lag_1",
        "y_roll_mean_6",
        "y_roll_mean_12",
        "y_lag_6",
    ]
    full_sel = full20[full20["feature"].isin(pick_full)].copy()
    full_sel["label"] = full_sel["feature"] + " (Full 20)"
    exog3["label"] = exog3["feature"] + " (SARIMAX 3)"

    combined = pd.concat([full_sel, exog3], ignore_index=True)
    # Cap huge singular values visually at 220 for readable chart
    cap = 220.0
    combined["is_singular"] = combined["vif"] > 1e6
    combined["plot_vif"] = np.where(combined["is_singular"], cap, combined["vif"])
    combined = combined.sort_values("plot_vif", ascending=True).reset_index(drop=True)

    colors = []
    for _, row in combined.iterrows():
        if row["feature_set"] == "sarimax_exog_3":
            colors.append(PALETTE["teal"])
        elif row["is_singular"]:
            colors.append(PALETTE["rose"])
        else:
            colors.append(PALETTE["gold"])

    y_pos = np.arange(len(combined))
    bars = ax2.barh(y_pos, combined["plot_vif"], color=colors, height=0.64, edgecolor="none")
    ax2.axvline(10.0, color=PALETTE["rose"], linestyle="--", linewidth=1.3, label="Ngưỡng đa cộng tuyến VIF = 10")
    ax2.axvline(5.0, color=PALETTE["teal"], linestyle=":", linewidth=1.2, label="Ngưỡng an toàn VIF = 5")

    for idx, (bar, row) in enumerate(zip(bars, combined.itertuples())):
        if row.is_singular:
            txt = "Suy biến (∞)"
            x_txt = cap + 4
            txt_color = PALETTE["rose"]
        else:
            txt = f"{row.vif:.2f}"
            x_txt = row.plot_vif + 4
            txt_color = PALETTE["ink"]
        ax2.text(x_txt, idx, txt, va="center", ha="left", fontsize=8.4, fontweight="bold", color=txt_color)

    ax2.set_yticks(y_pos)
    ax2.set_yticklabels(combined["label"], fontsize=8.5)
    ax2.set_xlim(0, 295)
    ax2.set_title("(B) Đa cộng tuyến VIF: Tập 20 biến vs 3 biến SARIMAX")
    ax2.set_xlabel("Chỉ số VIF (cắt hiển thị tại 220 cho hạng suy biến)")
    ax2.grid(True, axis="x", linestyle="--", alpha=0.5, color=PALETTE["grid"])
    ax2.legend(loc="lower right", fontsize=8.2, frameon=True, framealpha=0.95)

    fig.suptitle(
        "Bằng chứng Thống kê: Đối thủ Granger-cause VN5% & Lý do SARIMAX chỉ chọn 3 biến",
        fontsize=12.5,
        fontweight="bold",
        color=PALETTE["ink"],
        y=1.02,
    )
    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def generate_ablation_chart(
    mh_df: pd.DataFrame, sarimax_ab_df: pd.DataFrame, out_path: Path
) -> Path:
    """Create 2-panel proof chart: XGBoost ablation & SARIMAX 5-variant ablation."""
    _configure_matplotlib()
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.6, 5.4), gridspec_kw={"width_ratios": [1.0, 1.15]})

    # Panel A: XGBoost Base vs Competitor across h=1, 3, 6
    horizons = [1, 3, 6]
    sub_mh = mh_df[(mh_df["eval_period"] == "2023-2025") & (mh_df["horizon"].isin(horizons))]
    base_mae = [float(sub_mh[(sub_mh["horizon"] == h) & (sub_mh["model_name"] == "xgb_base")]["mae"].iloc[0]) for h in horizons]
    comp_mae = [float(sub_mh[(sub_mh["horizon"] == h) & (sub_mh["model_name"] == "xgb_competitor")]["mae"].iloc[0]) for h in horizons]
    gain_shares = {1: "24.5%", 3: "26.0%", 6: "39.3%"}

    x = np.arange(len(horizons))
    w = 0.34
    b1 = ax1.bar(x - w / 2, base_mae, width=w, color=PALETTE["slate"], label="xgb_base (14 biến nội sinh + chi phí)")
    b2 = ax1.bar(x + w / 2, comp_mae, width=w, color=PALETTE["teal"], label="xgb_competitor (+6 biến đối thủ)")

    for i, h in enumerate(horizons):
        pct = (comp_mae[i] - base_mae[i]) / base_mae[i] * 100.0
        ax1.text(x[i] - w / 2, base_mae[i] + 1.2, f"{base_mae[i]:.2f}", ha="center", va="bottom", fontsize=8.8, color="#334155")
        ax1.text(x[i] + w / 2, comp_mae[i] + 1.2, f"{comp_mae[i]:.2f}", ha="center", va="bottom", fontsize=8.8, fontweight="bold", color=PALETTE["teal"])
        top_y = max(base_mae[i], comp_mae[i]) + 6.8
        ax1.text(
            x[i],
            top_y,
            f"MAE {pct:.1f}%\nGain đối thủ: {gain_shares[h]}",
            ha="center",
            va="bottom",
            fontsize=8.2,
            fontweight="bold",
            color=PALETTE["teal"],
            bbox={"boxstyle": "round,pad=0.25", "fc": "#f0fdfa", "ec": "#99f6e4", "lw": 0.8},
        )

    ax1.set_xticks(x)
    ax1.set_xticklabels(["h = 1 tháng", "h = 3 tháng", "h = 6 tháng"], fontsize=9.5, fontweight="bold")
    ax1.set_ylim(0, 86)
    ax1.set_ylabel("Test MAE 2023–2025 (USD/tấn)")
    ax1.set_title("(A) Bóc tách XGBoost: Giá trị 6 biến Đối thủ")
    ax1.grid(True, axis="y", linestyle="--", alpha=0.5, color=PALETTE["grid"])
    ax1.legend(loc="upper left", fontsize=8.4, frameon=True, framealpha=0.95)

    # Panel B: SARIMAX ablation at h=1 (Test MAE vs Train BIC)
    s_h1 = sarimax_ab_df[sarimax_ab_df["horizon"] == 1].copy()
    label_map = {
        "sarima_univariate": "Univariate\n(0 exog)",
        "sarimax_costs_only": "Costs only\n(urea, oil)",
        "sarimax_competitors_3": "Competitors 3\n(Đã chọn ★)",
        "sarimax_comp_plus_costs_5": "Comp + Costs\n(5 exog)",
        "sarimax_comp_plus_spreads_5": "Comp + Spreads\n(5 exog)",
    }
    order_keys = [
        "sarima_univariate",
        "sarimax_costs_only",
        "sarimax_competitors_3",
        "sarimax_comp_plus_costs_5",
        "sarimax_comp_plus_spreads_5",
    ]
    s_h1["sort_idx"] = s_h1["variant"].map({k: idx for idx, k in enumerate(order_keys)})
    s_h1 = s_h1.sort_values("sort_idx").reset_index(drop=True)

    x2 = np.arange(len(s_h1))
    bar_colors = [
        PALETTE["teal"] if v == "sarimax_competitors_3" else (PALETTE["rose"] if v == "sarimax_costs_only" else PALETTE["blue"])
        for v in s_h1["variant"]
    ]
    bars2 = ax2.bar(x2, s_h1["test_mae_2023_2025"], width=0.52, color=bar_colors, alpha=0.88, label="Test MAE h=1 (USD/tấn, cột)")
    for bar, val in zip(bars2, s_h1["test_mae_2023_2025"]):
        ax2.text(bar.get_x() + bar.get_width() / 2, val + 0.35, f"{val:.2f}", ha="center", va="bottom", fontsize=8.6, fontweight="bold", color=PALETTE["ink"])

    ax2.set_xticks(x2)
    ax2.set_xticklabels([label_map[v] for v in s_h1["variant"]], fontsize=8.4)
    ax2.set_ylim(0, 18.5)
    ax2.set_ylabel("Test MAE h=1 (USD/tấn)")
    ax2.set_title("(B) Bóc tách SARIMAX (h=1): MAE Test & BIC trên Train")
    ax2.grid(True, axis="y", linestyle="--", alpha=0.5, color=PALETTE["grid"])

    ax2_bic = ax2.twinx()
    ax2_bic.plot(
        x2,
        s_h1["train_bic"],
        color=PALETTE["gold"],
        marker="o",
        linewidth=2.2,
        markersize=7,
        label="Train BIC (thấp hơn = tốt hơn)",
    )
    for xi, bic in zip(x2, s_h1["train_bic"]):
        offset = -1.7 if xi == 2 else 1.2
        va = "top" if xi == 2 else "bottom"
        ax2_bic.text(
            xi,
            bic + offset,
            f"BIC {bic:.1f}",
            ha="center",
            va=va,
            fontsize=8.0,
            fontweight="bold",
            color=PALETTE["gold"],
            bbox={"boxstyle": "round,pad=0.2", "fc": "#ffffff", "ec": PALETTE["gold"], "alpha": 0.95, "lw": 0.8},
        )
    ax2_bic.set_ylim(-566, -538)
    ax2_bic.set_ylabel("Train BIC (càng âm càng tốt)", color=PALETTE["gold"])
    ax2_bic.tick_params(axis="y", colors=PALETTE["gold"])

    # Combine legends cleanly
    h1_leg, l1_leg = ax2.get_legend_handles_labels()
    h2_leg, l2_leg = ax2_bic.get_legend_handles_labels()
    ax2.legend(h1_leg + h2_leg, l1_leg + l2_leg, loc="upper right", fontsize=8.0, frameon=True, framealpha=0.95)

    fig.suptitle(
        "Thực nghiệm Bóc tách Biến (Ablation): XGBoost thắng nhờ Đối thủ ở h=1..6; SARIMAX tối ưu ở 3 Đối thủ",
        fontsize=12.2,
        fontweight="bold",
        color=PALETTE["ink"],
        y=1.02,
    )
    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def _img_b64(rel_path: str) -> str:
    full = ROOT / rel_path
    if not full.exists():
        raise FileNotFoundError(f"Missing required chart artifact: {full}")
    raw = full.read_bytes()
    return "data:image/png;base64," + base64.b64encode(raw).decode("ascii")


def _render_table(
    table_id: str,
    caption: str,
    headers: list[str],
    rows: list[list[str]],
    numeric_cols: set[int] | None = None,
    row_highlights: dict[int, str] | None = None,
) -> str:
    """Render an accessible responsive table following modern-web-guidance."""
    numeric_cols = numeric_cols or set()
    row_highlights = row_highlights or {}

    # CSS variables --label-2..--label-N for container-query stacked layout
    css_vars = "; ".join(f'--label-{idx + 1}: "{html.escape(h)}"' for idx, h in enumerate(headers) if idx > 0)

    thead_cells = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
    body_rows = []
    for r_idx, row in enumerate(rows):
        row_cls = f' class="{row_highlights[r_idx]}"' if r_idx in row_highlights else ""
        cells = []
        for c_idx, val in enumerate(row):
            if c_idx == 0:
                cells.append(f"<th>{val}</th>")
            else:
                cls = ' class="num"' if c_idx in numeric_cols else ""
                cells.append(f"<td{cls}>{val}</td>")
        body_rows.append(f"<tr{row_cls}>{''.join(cells)}</tr>")

    return f"""
<div tabindex="0" role="region" aria-labelledby="{table_id}-cap" class="table-wrapper">
  <table style='{css_vars}'>
    <caption id="{table_id}-cap">{html.escape(caption)}</caption>
    <thead><tr>{thead_cells}</tr></thead>
    <tbody>{''.join(body_rows)}</tbody>
  </table>
</div>"""


def _figure_card(img_src: str, title: str, caption: str, alt: str) -> str:
    safe_title = html.escape(title)
    safe_cap = html.escape(caption)
    safe_alt = html.escape(alt)
    return f"""
<figure class="chart-card">
  <button type="button" class="chart-trigger" data-title="{safe_title}" data-caption="{safe_cap}" aria-label="Phóng to biểu đồ: {safe_title}">
    <img src="{img_src}" alt="{safe_alt}" loading="lazy" />
    <span class="zoom-badge" aria-hidden="true">Phóng to</span>
  </button>
  <figcaption>
    <strong>{safe_title}</strong>
    <span>{safe_cap}</span>
  </figcaption>
</figure>"""


def build_html(
    charts: dict[str, str],
    sarimax_ab: pd.DataFrame,
    mh_df: pd.DataFrame,
    future_df: pd.DataFrame,
    comp_df: pd.DataFrame,
) -> str:
    """Assemble the complete standalone interactive HTML presentation."""
    # Build Horizon 1..6 table rows dynamically from verified CSV
    mh_rows = []
    sub_23_25 = mh_df[mh_df["eval_period"] == "2023-2025"]
    best_labels = {
        1: ("sarimax_exog", "MASE = 0.7620 · MAPE 2.24%"),
        2: ("sarimax_exog", "MASE = 0.8634 · MAPE 4.64%"),
        3: ("sarimax_exog", "MASE = 0.9200 · MAPE 7.56%"),
        4: ("xgb_base", "MASE = 0.8993 · MAPE 9.50%"),
        5: ("xgb_competitor", "MASE = 0.8277 · MAPE 10.54%"),
        6: ("xgb_competitor", "MASE = 0.8534 · MAPE 13.08%"),
    }
    mh_highlights = {0: "row-teal", 1: "row-teal", 2: "row-teal", 4: "row-gold", 5: "row-gold"}
    for h in range(1, 7):
        vals = {}
        for m in ["naive", "sarima", "xgb_base", "xgb_competitor", "sarimax_exog"]:
            vals[m] = float(sub_23_25[(sub_23_25["horizon"] == h) & (sub_23_25["model_name"] == m)]["mae"].iloc[0])
        winner_m, winner_note = best_labels[h]
        row = [f"h = {h} tháng"]
        for m in ["naive", "sarima", "xgb_base", "xgb_competitor", "sarimax_exog"]:
            formatted = f"{vals[m]:.2f}"
            row.append(f"<strong>{formatted}</strong>" if m == winner_m else formatted)
        row.append(f"<span class='pill pill-teal'>{html.escape(winner_m)}</span> <small>{html.escape(winner_note)}</small>")
        mh_rows.append(row)

    mh_table_html = _render_table(
        table_id="tbl-mh-metrics",
        caption="Test MAE (USD/tấn) theo từng chân trời h = 1..6 trên giai đoạn 2023–2025 (n = 36 tháng)",
        headers=["Chân trời", "naive", "sarima", "xgb_base", "xgb_competitor", "sarimax_exog", "Mô hình tốt nhất"],
        rows=mh_rows,
        numeric_cols={1, 2, 3, 4, 5},
        row_highlights=mh_highlights,
    )

    # Future 2026 forecast table dynamically from CSV
    future_rows = []
    for h in range(1, 7):
        sub_h = future_df[future_df["horizon"] == h]
        m_key = str(sub_h["month_start"].iloc[0])[:7]
        row = [f"{m_key} (h={h})"]
        rec_model = "sarimax_exog" if h <= 3 else ("xgb_base" if h == 4 else "xgb_competitor")
        for m in ["naive", "sarima", "xgb_base", "xgb_competitor", "sarimax_exog"]:
            r = sub_h[sub_h["model_name"] == m].iloc[0]
            pred = float(r["predicted_usd_t"])
            lo = float(r["lower_95"])
            hi = float(r["upper_95"])
            cell = f"<strong>{pred:.2f}</strong><br><small>({lo:.1f}–{hi:.1f})</small>" if m == rec_model else f"{pred:.2f}<br><small>({lo:.1f}–{hi:.1f})</small>"
            row.append(cell)
        future_rows.append(row)

    future_table_html = _render_table(
        table_id="tbl-future-2026",
        caption="Dự báo giá gạo VN 5% tấm giai đoạn 2026-01..2026-06 (USD/tấn, gốc 2025-12 = 351.91 USD/tấn, kèm khoảng 95%)",
        headers=["Tháng (h)", "naive", "sarima (CI 95%)", "xgb_base (PI 95%)", "xgb_competitor (PI 95%)", "sarimax_exog (CI 95%)"],
        rows=future_rows,
        numeric_cols={1, 2, 3, 4, 5},
    )

    # SARIMAX ablation table from CSV
    ab_rows = []
    ab_highlights = {}
    variant_names = {
        "sarima_univariate": "sarima_univariate (none)",
        "sarimax_costs_only": "sarimax_costs_only (urea, oil)",
        "sarimax_competitors_3": "sarimax_competitors_3 (Đã chọn)",
        "sarimax_comp_plus_costs_5": "sarimax_comp_plus_costs_5 (+urea, oil)",
        "sarimax_comp_plus_spreads_5": "sarimax_comp_plus_spreads_5 (+spreads)",
    }
    for idx, r in enumerate(sarimax_ab.itertuples()):
        if r.variant == "sarimax_competitors_3":
            ab_highlights[idx] = "row-teal"
        v_disp = f"<strong>{html.escape(variant_names.get(r.variant, r.variant))}</strong>" if r.variant == "sarimax_competitors_3" else html.escape(variant_names.get(r.variant, r.variant))
        ab_rows.append(
            [
                f"h={r.horizon}",
                v_disp,
                str(r.n_exog),
                str(r.n_params),
                f"{r.train_aic:.2f}",
                f"{r.train_bic:.2f}",
                f"<strong>{r.test_mae_2023_2025:.2f}</strong>" if r.variant == "sarimax_competitors_3" else f"{r.test_mae_2023_2025:.2f}",
                f"{r.test_mape_2023_2025:.2f}%",
                f"{r.test_mae_2023:.2f}",
            ]
        )

    sarimax_ab_table_html = _render_table(
        table_id="tbl-sarimax-ablation",
        caption="Thực nghiệm bóc tách biến ngoại sinh trên SARIMAX qua các chân trời h = 1, 3, 6",
        headers=["Chân trời", "Biến thể SARIMAX", "Exog", "Tham số", "Train AIC", "Train BIC", "Test MAE", "Test MAPE", "2023 MAE"],
        rows=ab_rows,
        numeric_cols={2, 3, 4, 5, 6, 7, 8},
        row_highlights=ab_highlights,
    )

    # Missingness & Exclusion table
    excl_rows = [
        ["<code>wb_vn5_usd_t</code>", "0.00% *(1 điểm warmup)*", "0.00%", "0.00%", "<span class='pill pill-teal'>Biến mục tiêu</span> Nội suy điểm 2009-03 trước mẫu 2010–2025."],
        ["<code>usda_vn5_usd_t</code>", "0.00%", "0.00%", "0.00%", "<span class='pill pill-rose'>Loại</span> Tương quan <strong>r = 0.9731</strong> với mục tiêu (cùng mặt hàng). Chỉ dùng đối chiếu chéo."],
        ["<code>usda_india_broken5_usd_t</code>", "10.26% (16/156)", "36.11% (13/36)", "<strong>92.86% (13/14)</strong>", "<span class='pill pill-gold'>Chuyển đổi</span> Bỏ giá thô, chuyển thành cờ nhị phân <code>india_white_quote_missing_lag_1</code>."],
        ["<code>usda_india_parb5_usd_t</code>", "12.18% (2010–2011)", "0.00%", "0.00%", "<span class='pill pill-teal'>Giữ</span> Mỏ neo giá Ấn Độ khi gạo trắng ngừng yết giá (100% đủ trên Test)."],
        ["<code>usda_pak5_usd_t</code>", "0.64% (1/156)", "0.00%", "0.00%", "<span class='pill pill-teal'>Giữ</span> Độ phủ 99.48% trên 2010–2025; Granger-cause mạnh nhất ở 6/6 độ trễ."],
        ["<code>urea / crude_oil / thai5</code>", "0.00%", "0.00%", "0.00%", "<span class='pill pill-teal'>Giữ nguyên</span> Đầy đủ 100% trên toàn bộ 204 tháng (2009–2025)."],
    ]
    excl_table_html = _render_table(
        table_id="tbl-exclusions",
        caption="Kiểm định tỷ lệ khuyết và quyết định loại/chuyển đổi biến từ bảng Gold (2010–2025)",
        headers=["Cột thô (Gold)", "Khuyết Train", "Khuyết Test", "Khuyết Ban Ấn Độ", "Quyết định & Bằng chứng"],
        rows=excl_rows,
        numeric_cols={1, 2, 3},
    )

    # XGBoost ablation table
    xgb_ab_rows = [
        ["h = 1 tháng", "<code>xgb_base</code> (14 biến)", "15.66", "21.57", "3.15%", "—", "27.21", "9.88"],
        ["h = 1 tháng", "<strong><code>xgb_competitor</code> (20 biến)</strong>", "<strong>12.50</strong>", "<strong>18.18</strong>", "<strong>2.51%</strong>", "<strong class='text-teal'>-20.21% (-3.16)</strong>", "<strong>20.67</strong> (-24.0%)", "<strong>8.41</strong> (-14.9%)"],
        ["h = 3 tháng", "<code>xgb_base</code> (14 biến)", "39.53", "51.61", "7.98%", "—", "70.30", "24.15"],
        ["h = 3 tháng", "<strong><code>xgb_competitor</code> (20 biến)</strong>", "<strong>37.97</strong>", "<strong>51.61</strong>", "<strong>7.58%</strong>", "<strong class='text-teal'>-3.96% (-1.56)</strong>", "<strong>66.49</strong> (-5.4%)", "<strong>23.71</strong> (-1.8%)"],
        ["h = 6 tháng", "<code>xgb_base</code> (14 biến)", "67.42", "87.15", "13.52%", "—", "109.82", "46.21"],
        ["h = 6 tháng", "<strong><code>xgb_competitor</code> (20 biến)</strong>", "<strong>65.55</strong>", "<strong>86.88</strong>", "<strong>13.08%</strong>", "<strong class='text-teal'>-2.76% (-1.86)</strong>", "<strong>106.29</strong> (-3.2%)", "<strong>45.18</strong> (-2.2%)"],
    ]
    xgb_ab_table_html = _render_table(
        table_id="tbl-xgb-ablation",
        caption="Thực nghiệm bóc tách có kiểm soát trên XGBoost (cùng TimeSeriesSplit(5), chỉ thêm 6 biến đối thủ)",
        headers=["Chân trời", "Mô hình", "MAE 23–25", "RMSE 23–25", "MAPE 23–25", "Giảm MAE nhờ đối thủ", "2023 MAE", "2024–25 MAE"],
        rows=xgb_ab_rows,
        numeric_cols={2, 3, 4, 5, 6, 7},
        row_highlights={1: "row-teal", 3: "row-teal", 5: "row-teal"},
    )

    # Direct vs Recursive comparison table (h=2..6 for xgb_base, xgb_competitor, sarimax_exog)
    dr_rows = []
    dr_highlights = {}
    comp_2325 = comp_df[(comp_df["eval_period"] == "2023-2025") & (comp_df["horizon"].isin([3, 4, 5, 6])) & (comp_df["model_name"].isin(["xgb_base", "xgb_competitor", "sarimax_exog"]))].copy()
    comp_2023 = comp_df[comp_df["eval_period"] == "2023"].set_index(["horizon", "model_name"])
    comp_2425 = comp_df[comp_df["eval_period"] == "2024-2025"].set_index(["horizon", "model_name"])
    for idx, r in enumerate(comp_2325.itertuples()):
        k = (int(r.horizon), str(r.model_name))
        d23 = float(comp_2023.loc[k, "direct_mae"])
        r23 = float(comp_2023.loc[k, "recursive_mae"])
        d24 = float(comp_2425.loc[k, "direct_mae"])
        r24 = float(comp_2425.loc[k, "recursive_mae"])
        if r.winner == "recursive":
            dr_highlights[idx] = "row-gold"
            win_badge = f"<span class='pill pill-gold'>Recursive</span>"
        else:
            dr_highlights[idx] = "row-teal"
            win_badge = f"<span class='pill pill-teal'>Direct</span>"
        dr_rows.append([
            f"h = {r.horizon}",
            f"<code>{html.escape(r.model_name)}</code>",
            f"<strong>{r.direct_mae:.2f}</strong>" if r.winner == "direct" else f"{r.direct_mae:.2f}",
            f"<strong>{r.recursive_mae:.2f}</strong>" if r.winner == "recursive" else f"{r.recursive_mae:.2f}",
            f"{r.delta_mae_rec_minus_dir:+.2f} ({r.pct_diff_mae:+.1f}%)",
            f"{r.direct_rmse:.2f} / {r.recursive_rmse:.2f}",
            f"{d23:.1f} vs {r23:.1f}",
            f"{d24:.1f} vs {r24:.1f}",
            win_badge,
        ])

    dir_rec_table_html = _render_table(
        table_id="tbl-dir-vs-rec",
        caption="So sánh Direct vs Recursive (h = 3..6 tháng, 2023–2025 & tách 2 giai đoạn 2023 / 2024–2025; naive & sarima bất biến = 0.00)",
        headers=["Chân trời", "Mô hình", "Direct MAE", "Recursive MAE", "Chênh (Rec - Dir)", "RMSE (Dir / Rec)", "2023 (D vs R)", "24–25 (D vs R)", "Tốt hơn (23–25)"],
        rows=dr_rows,
        numeric_cols={2, 3, 4, 5, 6, 7},
        row_highlights=dr_highlights,
    )

    return f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Trình bày Trực quan: Lý do Chọn biến &amp; Dự báo Giá Gạo VN 5% Tấm (1–6 tháng)</title>
  <style>
    :root {{
      --bg: #f8fafc;
      --surface: #ffffff;
      --surface-alt: #f1f5f9;
      --ink: #0f172a;
      --muted: #475569;
      --border: #cbd5e1;
      --border-soft: #e2e8f0;
      --teal: #0f766e;
      --teal-soft: #f0fdfa;
      --teal-border: #99f6e4;
      --gold: #b45309;
      --gold-soft: #fffbeb;
      --gold-border: #fde68a;
      --rose: #be123c;
      --rose-soft: #fff1f2;
      --blue: #1d4ed8;
      --blue-soft: #eff6ff;
      --radius: 14px;
      --shadow: 0 4px 18px rgba(15, 23, 42, 0.06);
      --font-sans: system-ui, -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      --font-mono: ui-monospace, "Cascadia Code", Consolas, monospace;
    }}

    * {{ box-sizing: border-box; }}
    html {{ scroll-behavior: smooth; }}
    body {{
      margin: 0;
      background: var(--bg);
      color: var(--ink);
      font-family: var(--font-sans);
      line-height: 1.6;
      -webkit-font-smoothing: antialiased;
    }}

    code {{
      font-family: var(--font-mono);
      font-size: 0.88em;
      background: #e2e8f0;
      color: #0f172a;
      padding: 0.1em 0.35em;
      border-radius: 5px;
    }}

    /* Top Control Bar */
    .topbar {{
      position: sticky;
      top: 0;
      z-index: 40;
      background: rgba(255, 255, 255, 0.94);
      backdrop-filter: blur(8px);
      border-bottom: 1px solid var(--border-soft);
      padding: 0.65rem 1.25rem;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 0.75rem;
    }}
    .brand {{
      display: flex;
      align-items: center;
      gap: 0.65rem;
      font-weight: 700;
      font-size: 0.96rem;
      color: var(--ink);
    }}
    .brand-dot {{
      width: 10px;
      height: 10px;
      border-radius: 50%;
      background: var(--teal);
      box-shadow: 0 0 0 4px var(--teal-soft);
    }}
    .controls {{
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 0.45rem;
    }}
    .btn {{
      appearance: none;
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--ink);
      border-radius: 8px;
      padding: 0.4rem 0.72rem;
      font-size: 0.84rem;
      font-weight: 600;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      gap: 0.35rem;
      transition: background 0.15s, border-color 0.15s;
    }}
    .btn:hover {{ background: var(--surface-alt); border-color: #94a3b8; }}
    .btn[aria-pressed="true"] {{
      background: var(--teal);
      color: #ffffff;
      border-color: var(--teal);
    }}
    .slide-nav {{
      display: none;
      align-items: center;
      gap: 0.35rem;
    }}
    body.slide-mode .slide-nav {{ display: inline-flex; }}
    .slide-counter {{
      font-family: var(--font-mono);
      font-size: 0.84rem;
      font-weight: 700;
      color: var(--teal);
      padding: 0 0.4rem;
    }}

    /* TOC Strip in Scroll Mode */
    .toc-bar {{
      background: var(--surface);
      border-bottom: 1px solid var(--border-soft);
      padding: 0.45rem 1.25rem;
      display: flex;
      gap: 0.4rem;
      overflow-x: auto;
      scrollbar-width: thin;
    }}
    body.slide-mode .toc-bar {{ display: none; }}
    .toc-link {{
      flex: none;
      text-decoration: none;
      color: var(--muted);
      font-size: 0.8rem;
      font-weight: 600;
      padding: 0.25rem 0.6rem;
      border-radius: 999px;
      background: var(--surface-alt);
      border: 1px solid transparent;
    }}
    .toc-link:hover {{ color: var(--teal); border-color: var(--teal-border); background: var(--teal-soft); }}

    /* Layout Container */
    main {{
      max-width: 1240px;
      margin: 0 auto;
      padding: 1.5rem 1.25rem 4rem;
      display: flex;
      flex-direction: column;
      gap: 2.25rem;
    }}
    body.slide-mode main {{
      min-height: calc(100vh - 64px);
      justify-content: center;
      padding-top: 1.2rem;
      padding-bottom: 2rem;
    }}
    body.slide-mode .slide {{ display: none; }}
    body.slide-mode .slide.active-slide {{ display: block; }}

    .slide {{
      background: var(--surface);
      border: 1px solid var(--border-soft);
      border-radius: 18px;
      box-shadow: var(--shadow);
      padding: 1.75rem;
      scroll-margin-top: 5.5rem;
    }}

    .slide-header {{
      display: flex;
      flex-wrap: wrap;
      align-items: baseline;
      justify-content: space-between;
      gap: 0.75rem;
      border-bottom: 2px solid var(--surface-alt);
      padding-bottom: 0.9rem;
      margin-bottom: 1.25rem;
    }}
    .slide-num {{
      font-family: var(--font-mono);
      font-size: 0.8rem;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--teal);
      background: var(--teal-soft);
      border: 1px solid var(--teal-border);
      padding: 0.18rem 0.55rem;
      border-radius: 999px;
    }}
    .slide h2 {{
      margin: 0.25rem 0 0;
      font-size: clamp(1.25rem, 2.2vw, 1.65rem);
      line-height: 1.28;
      color: var(--ink);
    }}
    .slide-sub {{
      margin: 0.25rem 0 0;
      color: var(--muted);
      font-size: 0.95rem;
    }}

    /* Talking Points ("Ý dẫn thuyết trình") */
    .talking-points {{
      background: linear-gradient(135deg, var(--gold-soft), #fffdf7);
      border: 1px solid var(--gold-border);
      border-left: 5px solid var(--gold);
      border-radius: 12px;
      padding: 0.95rem 1.15rem;
      margin-bottom: 1.25rem;
    }}
    body.hide-notes .talking-points {{ display: none; }}
    .tp-label {{
      font-size: 0.78rem;
      font-weight: 800;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--gold);
      margin-bottom: 0.35rem;
      display: flex;
      align-items: center;
      gap: 0.4rem;
    }}
    .talking-points p {{ margin: 0.25rem 0; font-size: 0.94rem; color: #451a03; }}
    .talking-points ul {{ margin: 0.35rem 0 0; padding-left: 1.2rem; color: #451a03; font-size: 0.92rem; }}
    .talking-points li {{ margin-bottom: 0.25rem; }}

    /* Grids & Cards */
    .grid-2 {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(310px, 1fr));
      gap: 1.15rem;
      align-items: start;
    }}
    .grid-3 {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 1rem;
    }}
    .grid-4 {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 0.95rem;
    }}

    .kpi-card {{
      background: var(--surface-alt);
      border: 1px solid var(--border-soft);
      border-radius: 12px;
      padding: 1rem 1.1rem;
    }}
    .kpi-card.teal {{ background: var(--teal-soft); border-color: var(--teal-border); }}
    .kpi-card.gold {{ background: var(--gold-soft); border-color: var(--gold-border); }}
    .kpi-card.blue {{ background: var(--blue-soft); border-color: #bfdbfe; }}
    .kpi-title {{ font-size: 0.8rem; font-weight: 700; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }}
    .kpi-val {{
      font-family: var(--font-mono);
      font-size: 1.55rem;
      font-weight: 800;
      color: var(--ink);
      margin: 0.25rem 0;
      font-variant-numeric: tabular-nums;
    }}
    .kpi-desc {{ font-size: 0.86rem; color: var(--muted); }}

    .info-card {{
      background: var(--surface);
      border: 1px solid var(--border-soft);
      border-radius: 12px;
      padding: 1rem 1.1rem;
    }}
    .info-card h3 {{ margin: 0 0 0.45rem; font-size: 1.02rem; color: var(--ink); }}
    .info-card p, .info-card ul {{ margin: 0.25rem 0; font-size: 0.91rem; color: var(--muted); }}
    .info-card ul {{ padding-left: 1.15rem; }}

    /* Pills & Text helpers */
    .pill {{
      display: inline-block;
      font-size: 0.76rem;
      font-weight: 700;
      padding: 0.12rem 0.5rem;
      border-radius: 999px;
      white-space: nowrap;
    }}
    .pill-teal {{ background: var(--teal-soft); color: var(--teal); border: 1px solid var(--teal-border); }}
    .pill-gold {{ background: var(--gold-soft); color: var(--gold); border: 1px solid var(--gold-border); }}
    .pill-rose {{ background: var(--rose-soft); color: var(--rose); border: 1px solid #fecdd3; }}
    .text-teal {{ color: var(--teal); }}
    .num {{ font-family: var(--font-mono); text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }}

    /* Chart Cards + Zoom Lightbox Trigger */
    .chart-card {{
      margin: 0;
      background: var(--surface);
      border: 1px solid var(--border-soft);
      border-radius: 12px;
      overflow: hidden;
      display: flex;
      flex-direction: column;
    }}
    .chart-trigger {{
      position: relative;
      padding: 0;
      border: 0;
      background: #ffffff;
      cursor: zoom-in;
      display: block;
      width: 100%;
    }}
    .chart-trigger img {{
      display: block;
      width: 100%;
      height: auto;
      object-fit: contain;
    }}
    .zoom-badge {{
      position: absolute;
      right: 10px;
      bottom: 10px;
      background: rgba(15, 23, 42, 0.78);
      color: #ffffff;
      font-size: 0.75rem;
      font-weight: 600;
      padding: 0.22rem 0.55rem;
      border-radius: 6px;
      pointer-events: none;
    }}
    .chart-card figcaption {{
      padding: 0.75rem 0.95rem;
      background: var(--surface-alt);
      border-top: 1px solid var(--border-soft);
      display: flex;
      flex-direction: column;
      gap: 0.2rem;
    }}
    .chart-card figcaption strong {{ font-size: 0.9rem; color: var(--ink); }}
    .chart-card figcaption span {{ font-size: 0.83rem; color: var(--muted); }}

    /* Modern Responsive Tables (modern-web-guidance: responsive-table) */
    .table-wrapper {{
      overflow: auto;
      max-inline-size: 100%;
      max-block-size: min(520px, 78vh);
      container-type: inline-size;
      border: 1px solid var(--border-soft);
      border-radius: 12px;
      background: var(--surface);
    }}
    .table-wrapper table {{
      width: 100%;
      border-collapse: separate;
      border-spacing: 0;
      font-size: 0.87rem;
    }}
    .table-wrapper caption {{
      caption-side: top;
      text-align: left;
      padding: 0.7rem 0.9rem;
      font-weight: 700;
      font-size: 0.9rem;
      color: var(--ink);
      background: var(--surface-alt);
      border-bottom: 1px solid var(--border-soft);
    }}
    .table-wrapper thead {{
      position: sticky;
      inset-block-start: 0;
      z-index: 2;
    }}
    .table-wrapper thead th {{
      background: #e2e8f0;
      color: var(--ink);
      font-weight: 700;
      text-align: left;
      padding: 0.6rem 0.75rem;
      border-bottom: 1px solid var(--border);
      white-space: nowrap;
    }}
    .table-wrapper tbody th,
    .table-wrapper tbody td {{
      padding: 0.58rem 0.75rem;
      border-bottom: 1px solid var(--border-soft);
      vertical-align: top;
    }}
    .table-wrapper tbody th {{
      position: sticky;
      inset-inline-start: 0;
      z-index: 1;
      background: #ffffff;
      text-align: left;
      font-weight: 700;
      color: var(--ink);
      white-space: nowrap;
    }}
    .table-wrapper tbody tr.row-teal th,
    .table-wrapper tbody tr.row-teal td {{ background: #f0fdfa; }}
    .table-wrapper tbody tr.row-gold th,
    .table-wrapper tbody tr.row-gold td {{ background: #fffbeb; }}

    @container (width < 600px) {{
      .table-wrapper table,
      .table-wrapper thead,
      .table-wrapper tbody,
      .table-wrapper tr,
      .table-wrapper th,
      .table-wrapper td {{
        display: block;
      }}
      .table-wrapper thead {{
        display: none;
      }}
      .table-wrapper tr {{
        margin-block-end: 1rem;
        border: 1px solid var(--border);
        border-radius: 10px;
        overflow: hidden;
      }}
      .table-wrapper tbody th {{
        position: sticky;
        inset-block-start: 0;
        z-index: 2;
        background: var(--surface-alt);
        border-bottom: 1px solid var(--border-soft);
      }}
      .table-wrapper tbody td {{
        text-align: left;
        white-space: normal;
      }}
      .table-wrapper td:nth-child(2)::before {{ content: var(--label-2) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(3)::before {{ content: var(--label-3) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(4)::before {{ content: var(--label-4) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(5)::before {{ content: var(--label-5) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(6)::before {{ content: var(--label-6) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(7)::before {{ content: var(--label-7) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(8)::before {{ content: var(--label-8) ": "; font-weight: 700; color: var(--muted); }}
      .table-wrapper td:nth-child(9)::before {{ content: var(--label-9) ": "; font-weight: 700; color: var(--muted); }}
    }}

    /* Accessible Tabs (modern-web-guidance: tabs) */
    .tabs {{
      margin-top: 0.75rem;
    }}
    .tablist {{
      display: flex;
      overflow-x: auto;
      border-bottom: 1px solid var(--border-soft);
      gap: 0.25rem;
      scrollbar-width: thin;
    }}
    .tablist [role="tab"] {{
      flex: none;
      position: relative;
      appearance: none;
      border: 0;
      background: transparent;
      color: var(--muted);
      font-family: var(--font-sans);
      font-size: 0.9rem;
      font-weight: 600;
      padding: 0.7rem 1rem;
      cursor: pointer;
      white-space: nowrap;
    }}
    .tablist [role="tab"]:hover {{ color: var(--ink); }}
    .tablist [role="tab"][aria-selected="true"] {{
      color: var(--teal);
    }}
    .tablist [role="tab"][aria-selected="true"]::after {{
      content: "";
      position: absolute;
      inset: auto 0 0;
      border-block-end: 3px solid var(--teal);
    }}
    .tabpanels {{
      display: grid;
    }}
    [role="tabpanel"] {{
      grid-area: 1 / 1;
    }}
    /* Put spacing/border/background on inner wrapper, NOT on [role="tabpanel"] itself */
    .tabpanel-inner {{
      margin-top: 0.9rem;
      padding: 1.15rem;
      border: 1px solid var(--border-soft);
      border-radius: 12px;
      background: var(--surface-alt);
    }}

    /* Q&A Details */
    details.qa {{
      border: 1px solid var(--border-soft);
      border-radius: 10px;
      padding: 0.75rem 1rem;
      background: var(--surface-alt);
      margin-bottom: 0.65rem;
    }}
    details.qa summary {{
      font-weight: 700;
      cursor: pointer;
      color: var(--ink);
    }}
    details.qa p {{
      margin: 0.55rem 0 0;
      font-size: 0.92rem;
      color: var(--muted);
    }}

    /* Light-Dismiss Modal Dialog (modern-web-guidance: light-dismiss-a-dialog) */
    dialog#chartLightbox {{
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 0;
      max-width: min(94vw, 1140px);
      max-height: 92vh;
      background: var(--surface);
      color: var(--ink);
      box-shadow: 0 24px 60px rgba(15, 23, 42, 0.35);
    }}
    dialog#chartLightbox::backdrop {{
      background-color: rgba(15, 23, 42, 0.65);
      backdrop-filter: blur(3px);
    }}
    .dlg-head {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 1rem;
      padding: 0.85rem 1.15rem;
      border-bottom: 1px solid var(--border-soft);
      background: var(--surface-alt);
    }}
    .dlg-head h3 {{ margin: 0; font-size: 1rem; }}
    .dlg-body {{
      padding: 1rem;
      overflow: auto;
      max-height: calc(92vh - 110px);
      text-align: center;
    }}
    .dlg-body img {{ max-width: 100%; height: auto; border-radius: 8px; }}
    .dlg-cap {{ margin: 0.65rem 0 0; font-size: 0.88rem; color: var(--muted); text-align: left; }}

    @media print {{
      .topbar, .toc-bar, .zoom-badge {{ display: none !important; }}
      body.slide-mode .slide {{ display: block !important; break-after: page; }}
      .slide {{ box-shadow: none; border: 1px solid #cbd5e1; break-inside: avoid; }}
      .table-wrapper {{ max-block-size: none; overflow: visible; }}
    }}
  </style>
</head>
<body>
  <header class="topbar">
    <div class="brand">
      <span class="brand-dot" aria-hidden="true"></span>
      <span>Dự báo Giá Gạo Xuất khẩu VN 5% Tấm — Hồ sơ Thuyết trình &amp; Bằng chứng Chọn biến</span>
    </div>
    <div class="controls">
      <div class="slide-nav" aria-label="Điều hướng slide">
        <button type="button" class="btn" id="btnPrev" title="Slide trước (←)">← Trước</button>
        <span class="slide-counter" id="slideCounter">01 / 11</span>
        <button type="button" class="btn" id="btnNext" title="Slide sau (→)">Sau →</button>
      </div>
      <button type="button" class="btn" id="btnSlideMode" aria-pressed="false" title="Chuyển chế độ Đọc / Trình chiếu (Phím P)">Trình chiếu (P)</button>
      <button type="button" class="btn" id="btnToggleNotes" aria-pressed="true" title="Ẩn/hiện hộp Ý dẫn thuyết trình (Phím N)">Ý dẫn (N)</button>
      <button type="button" class="btn" id="btnPrint" title="In hoặc Lưu thành PDF">Xuất PDF</button>
    </div>
  </header>

  <nav class="toc-bar" aria-label="Mục lục nhanh">
    <a class="toc-link" href="#slide-1">1. Tổng quan &amp; 3 Trụ cột</a>
    <a class="toc-link" href="#slide-2">2. Lọc dữ liệu Gold</a>
    <a class="toc-link" href="#slide-3">3. Chuỗi thời gian &amp; SARIMA</a>
    <a class="toc-link" href="#slide-4">4. Ma trận 5 Mô hình</a>
    <a class="toc-link" href="#slide-5">5. Proof Granger &amp; VIF</a>
    <a class="toc-link" href="#slide-6">6. Proof Ablation</a>
    <a class="toc-link" href="#slide-7">7. Kết quả h=1 (2023–25)</a>
    <a class="toc-link" href="#slide-8">8. Đa chân trời h=1..6</a>
    <a class="toc-link" href="#slide-9">9. Direct vs Recursive</a>
    <a class="toc-link" href="#slide-10">10. Dự báo 2026 (6 tháng)</a>
    <a class="toc-link" href="#slide-11">11. DQ19 &amp; Hỏi đáp</a>
  </nav>

  <main>
    <!-- SLIDE 1 -->
    <section id="slide-1" class="slide active-slide" data-slide="1">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 01 / 11</span>
          <h2>Tổng quan: Hệ thống Dự báo Đa chân trời &amp; 3 Trụ cột Chọn biến</h2>
          <p class="slide-sub">Dữ liệu Gold <code>2009-01..2025-12</code> (204 tháng) · Mart <code>2010–2025</code> (Train 156 tháng · Test 36 tháng)</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Mở đầu — 45 giây)</div>
        <p>“Bài toán của chúng tôi không chỉ là chạy một mô hình để ra con số, mà là xây dựng một quy trình dự báo giá gạo xuất khẩu Việt Nam 5% tấm vừa đạt độ chính xác cao từ 1 đến 6 tháng, vừa chứng minh được cơ sở kinh tế và tuyệt đối không rò rỉ dữ liệu tương lai.”</p>
        <ul>
          <li><strong>Chuyển ý vào số liệu:</strong> “Ở chân trời 1 tháng, <code>sarimax_exog</code> đạt sai số <strong>11.21 USD/tấn (MAPE 2.24%)</strong>; khi kéo dài ra 6 tháng, <code>xgb_competitor</code> dẫn đầu với <strong>MASE 0.8534</strong> — tốt hơn 14.7% so với benchmark Naive.”</li>
        </ul>
      </div>

      <div class="grid-4" style="margin-bottom: 1.2rem;">
        <div class="kpi-card teal">
          <div class="kpi-title">Ngắn hạn (h = 1 tháng)</div>
          <div class="kpi-val">11.21 USD/t</div>
          <div class="kpi-desc"><code>sarimax_exog</code> · MAPE <strong>2.24%</strong> · MASE <strong>0.7620</strong> (giảm 23.8% lỗi so với Naive)</div>
        </div>
        <div class="kpi-card gold">
          <div class="kpi-title">Trung hạn (h = 6 tháng)</div>
          <div class="kpi-val">65.55 USD/t</div>
          <div class="kpi-desc"><code>xgb_competitor</code> · MAPE <strong>13.08%</strong> · MASE <strong>0.8534</strong> (tốt nhất trong 5 mô hình)</div>
        </div>
        <div class="kpi-card blue">
          <div class="kpi-title">Kiểm toán Chống rò rỉ</div>
          <div class="kpi-val">DQ19 PASS</div>
          <div class="kpi-desc"><code>max_param_drift = 0.0</code> · Counterfactual diff trước <code>2023-07 = 0.0</code> ở cả h=1, 3, 6</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-title">Phạm vi Thực nghiệm</div>
          <div class="kpi-val">5 × 6</div>
          <div class="kpi-desc">5 họ mô hình × 6 chân trời (1–6 tháng) · Dự báo tương lai <code>2026-01..2026-06</code></div>
        </div>
      </div>

      <div class="grid-3">
        <div class="info-card">
          <h3>1. Cơ sở Kinh tế Thị trường Gạo</h3>
          <p>Mỗi biến đại diện cho một cơ chế hình thành giá FOB thực: (i) động lượng &amp; hồi quy về trung bình, (ii) mùa vụ ĐBSCL, (iii) chi phí Urê &amp; dầu thô, (iv) cạnh tranh Thái Lan, Ấn Độ, Pakistan.</p>
        </div>
        <div class="info-card">
          <h3>2. Bằng chứng Thống kê (Train 2010–22)</h3>
          <p>Mọi lựa chọn biến đều có proof định lượng: kiểm định dừng ADF/KPSS, ACF/PACF, Granger causality, đa cộng tuyến VIF, thực nghiệm bóc tách (ablation) và Permutation Importance.</p>
        </div>
        <div class="info-card">
          <h3>3. Kỷ luật Nhân quả DQ19</h3>
          <p>Tại gốc <code>o = t - h</code> dự báo <code>y_t</code>, 100% đặc trưng chỉ dùng thông tin tại <code>≤ o</code> (độ trễ ≥ h). Tuyệt đối không dùng tập Test 2023–2025 để chọn biến hay tune tham số.</p>
        </div>
      </div>
    </section>

    <!-- SLIDE 2 -->
    <section id="slide-2" class="slide" data-slide="2">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 02 / 11</span>
          <h2>Làm sạch Dữ liệu Gold: Tại sao Loại <code>usda_vn5</code> &amp; Mã hóa Lệnh cấm Ấn Độ?</h2>
          <p class="slide-sub">Kiểm định tỷ lệ khuyết và tương quan chéo trước khi tạo bảng đặc trưng <code>forecasting_mart.csv</code></p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Khi chiếu biểu đồ Missingness &amp; WB vs USDA)</div>
        <ul>
          <li><strong>Điểm nhấn 1 — Tránh biến trùng lặp:</strong> “Nhiều người hỏi vì sao có sẵn cột <code>usda_vn5</code> mà không đưa vào mô hình? Biểu đồ phải cho thấy nó bám sát <code>wb_vn5</code> với <strong>r = 0.9731</strong>. Đưa vào không tạo thông tin mới mà chỉ là ‘nhìn đáp án’ từ một nguồn báo giá khác của cùng mặt hàng.”</li>
          <li><strong>Điểm nhấn 2 — Biến sự khuyết thành tín hiệu:</strong> “Trên heatmap bên trái, cột gạo trắng Ấn Độ mất yết giá tới <strong>92.86% (13/14 tháng)</strong> đúng giai đoạn cấm xuất khẩu 07/2023–08/2024. Thay vì điền giá giả, chúng tôi chuyển nó thành cờ nhị phân <code>india_white_quote_missing_lag_1</code> và giữ <code>india_parb</code> làm mỏ neo.”</li>
        </ul>
      </div>

      <div class="grid-2" style="margin-bottom: 1.15rem;">
        {_figure_card(charts["missing_heatmap"], "Bản đồ Dữ liệu Khuyết 2005–2025", "Gạo trắng Ấn Độ biến mất 13/14 tháng trong đợt cấm xuất khẩu 2023–2024; Thái Lan, Urê, Dầu thô phủ 100%.", "Heatmap dữ liệu khuyết các chuỗi giá gạo và chi phí")}
        {_figure_card(charts["wb_vs_usda"], "Đối chiếu World Bank vs USDA VN 5% Tấm (2010–2025)", "Hai chuỗi đồng biến rất chặt (r = 0.9731, MAE = 14.13 USD/t), chứng minh usda_vn5 chỉ là thước đo thay thế cùng mặt hàng.", "Biểu đồ so sánh giá World Bank và USDA VN 5% tấm")}
      </div>

      {excl_table_html}
    </section>

    <!-- SLIDE 3 -->
    <section id="slide-3" class="slide" data-slide="3">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 03 / 11</span>
          <h2>Cấu trúc Chuỗi thời gian &amp; Bằng chứng chọn <code>SARIMA(2,1,1)(0,0,0)[12]</code></h2>
          <p class="slide-sub">Giải trình toán học cho biến đổi <code>log(y_t)</code>, sai phân bậc 1 (<code>d = 1</code>) và không dùng bậc mùa vụ SARIMA</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Giải thích cấu hình SARIMA)</div>
        <ul>
          <li><strong>Tại sao lấy log &amp; sai phân d=1?</strong> “Trên biểu đồ chuỗi giá 2010–2025, biên độ biến động nở rộng khi giá vọt qua 650 USD/tấn (2023), đồng thời chuỗi gốc không dừng trên toàn mẫu (<code>ADF p = 0.0691</code>). Sau <code>log</code> và sai phân bậc 1, chuỗi dừng rất mạnh với <strong>ADF = -8.09 (p = 0.0000)</strong> và <strong>KPSS = 0.066</strong>.”</li>
          <li><strong>Tại sao (2,1,1)(0,0,0)[12]?</strong> “Trên biểu đồ PACF tập Train có đúng 2 gai ngắn hạn ở lag 1 (0.452) và lag 2 (-0.199), không có gai chu kỳ tại lag 12. Vì vậy lưới AIC chọn <code>SARIMA(2,1,1)(0,0,0)[12]</code> (AIC = -567.06) và kiểm định phần dư Ljung-Box đạt <strong>p = 0.9149</strong> (nhiễu trắng hoàn toàn).”</li>
        </ul>
      </div>

      <div class="grid-4" style="margin-bottom: 1.15rem;">
        <div class="kpi-card">
          <div class="kpi-title">Chuỗi gốc (Full 2010–25)</div>
          <div class="kpi-val">p = 0.0691</div>
          <div class="kpi-desc">ADF = -2.7295 → Không dừng ở mức 5%</div>
        </div>
        <div class="kpi-card teal">
          <div class="kpi-title">Sau log_diff_1 (Train)</div>
          <div class="kpi-val">ADF = -8.09</div>
          <div class="kpi-desc"><code>p = 0.0000</code> · KPSS = 0.0662 (<code>p = 0.1000</code>)</div>
        </div>
        <div class="kpi-card blue">
          <div class="kpi-title">Tiêu chuẩn AIC nhỏ nhất</div>
          <div class="kpi-val">-567.06</div>
          <div class="kpi-desc"><code>SARIMA(2,1,1)(0,0,0)[12]</code> đứng đầu Top 5 Box-Jenkins</div>
        </div>
        <div class="kpi-card teal">
          <div class="kpi-title">Phần dư White Noise</div>
          <div class="kpi-val">p = 0.9149</div>
          <div class="kpi-desc">Ljung-Box lag 12 trên toàn chuỗi (<code>p &gt;= 0.05</code>)</div>
        </div>
      </div>

      <div class="grid-3">
        {_figure_card(charts["eda_ts"], "Chuỗi giá mục tiêu wb_vn5_usd_t", "Biên độ biến động thay đổi rõ theo mặt bằng giá → cần biến đổi log(y_t) để ổn định phương sai.", "Chuỗi thời gian giá gạo VN 5% tấm")}
        {_figure_card(charts["eda_decomp"], "Phân rã Mùa vụ trên Train (2010–2022)", "Nhịp mùa vụ thu hoạch ĐBSCL: giảm nhẹ đầu vụ Đông Xuân (T1–T3), tăng cuối năm (T10–T11).", "Phân rã thành phần xu hướng và mùa vụ trên tập Train")}
        {_figure_card(charts["eda_acf"], "ACF & PACF của sai phân log trên Train", "PACF có gai tại lag 1 (0.452) và lag 2 (-0.199); không có gai mùa vụ mạnh tại lag 12.", "Biểu đồ ACF và PACF của sai phân bậc 1 trên tập Train")}
      </div>
    </section>

    <!-- SLIDE 4 -->
    <section id="slide-4" class="slide" data-slide="4">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 04 / 11</span>
          <h2>Kiến trúc 5 Mô hình &amp; Vai trò Từng Nhóm Biến (Chọn Tab xem chi tiết)</h2>
          <p class="slide-sub">So sánh công thức mục tiêu, bộ biến đầu vào, xử lý <code>NaN</code> và vai trò thực nghiệm của từng mô hình</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Giải thích thiết kế 5 mô hình theo bậc thang tăng tiến)</div>
        <p>“Chúng tôi thiết kế 5 mô hình theo bậc thang kiểm chứng: bắt đầu từ <code>naive</code> (chặn dưới), đến đơn biến <code>sarima</code>, lên cây quyết định nội sinh <code>xgb_base</code> (14 biến), bổ sung 6 biến đối thủ thành <code>xgb_competitor</code> (20 biến), và đối chiếu với mô hình kinh tế lượng gọn nhẹ <code>sarimax_exog</code> (chỉ 3 biến đối thủ).”</p>
      </div>

      <div class="tabs">
        <div class="tablist" focusgroup="tablist nomemory" aria-label="Chi tiết 5 mô hình dự báo">
          <button type="button" role="tab" id="tab-naive" aria-selected="true" focusgroupstart>1. naive (Chuẩn gốc)</button>
          <button type="button" role="tab" id="tab-sarima" aria-selected="false">2. sarima (Đơn biến)</button>
          <button type="button" role="tab" id="tab-xgb-base" aria-selected="false">3. xgb_base (14 biến)</button>
          <button type="button" role="tab" id="tab-xgb-comp" aria-selected="false">4. xgb_competitor (20 biến)</button>
          <button type="button" role="tab" id="tab-sarimax" aria-selected="false">5. sarimax_exog (3 exog)</button>
        </div>

        <div class="tabpanels">
          <div role="tabpanel" aria-labelledby="tab-naive" tabindex="0">
            <div class="tabpanel-inner">
              <h3><code>naive</code> — Random Walk Benchmark đa chân trời</h3>
              <p><strong>Biến đầu vào:</strong> Duy nhất giá quan sát tại gốc dự báo <code>o = t - h</code>: <code>ŷ<sub>t|t-h</sub> = y<sub>t-h</sub></code>.</p>
              <ul>
                <li><strong>Lý do chọn:</strong> Trong dự báo hàng hóa cơ bản, mọi mô hình phức tạp bắt buộc phải thắng được Random Walk (<code>MASE &lt; 1.0</code>) mới chứng minh học được tín hiệu thực chất.</li>
                <li><strong>Hiệu năng chuẩn:</strong> <code>h=1</code> MAE = <strong>14.71 USD/t</strong> (MAPE 3.01%); <code>h=3</code> MAE = <strong>39.88</strong>; <code>h=6</code> MAE = <strong>76.81 USD/t</strong>.</li>
              </ul>
            </div>
          </div>

          <div role="tabpanel" aria-labelledby="tab-sarima" hidden="until-found">
            <div class="tabpanel-inner">
              <h3><code>sarima</code> — ARIMA(2,1,1)(0,0,0)[12] trên <code>log(y_t)</code></h3>
              <p><strong>Biến đầu vào:</strong> Chỉ chuỗi giá mục tiêu đơn biến <code>log(wb_vn5_usd_t)</code>, sai phân bậc 1.</p>
              <ul>
                <li><strong>Lý do chọn cấu trúc:</strong> Đo xem bản thân lịch sử tự thân của giá gạo VN khai thác được tối đa bao nhiêu thông tin tuyến tính.</li>
                <li><strong>Giới hạn thực nghiệm:</strong> Khá ổn ở <code>h=1</code> (MAE <strong>14.29</strong>, MASE 0.97), nhưng khi sang <code>h=3..6</code> dự báo hội tụ nhanh về đường phẳng và tụt lại phía sau Naive (<code>h=6</code> MAE <strong>84.10</strong> vs Naive 76.81).</li>
              </ul>
            </div>
          </div>

          <div role="tabpanel" aria-labelledby="tab-xgb-base" hidden="until-found">
            <div class="tabpanel-inner">
              <h3><code>xgb_base</code> — 14 đặc trưng Nội sinh, Mùa vụ &amp; Chi phí đầu vào</h3>
              <p><strong>Mục tiêu huấn luyện:</strong> Dự báo phần chênh lệch <code>Δy<sub>t,h</sub> = y<sub>t</sub> - y<sub>t-h</sub></code> rồi cộng lại với gốc <code>y<sub>t-h</sub></code> để <strong>không bị kẹt trần đỉnh Train (580.54 USD/t)</strong>.</p>
              <ul>
                <li><strong>5 biến trễ động lượng</strong> (<code>y_lag_1,2,3,6,12</code>): tương quan âm mạnh với <code>Δy</code> (mean-reversion), <code>y_lag_1/2</code> đứng #1 Gain ở cả h=1, 3, 6.</li>
                <li><strong>6 biến trượt &amp; biến động</strong> (<code>y_roll_mean_3/6/12</code>, <code>y_roll_std_3/6/12</code>): <code>y_roll_mean_3</code> đứng Top 2 Gain ở cả 3 chân trời (11.4%–12.8%).</li>
                <li><strong>1 biến mùa vụ</strong> (<code>month_of_year</code>): Đông Xuân (T1: -12.91, T2: -10.96 USD/t) vs cuối năm (T11: +5.47 USD/t), Permutation Importance dương ở mọi h.</li>
                <li><strong>2 biến chi phí</strong> (<code>urea_lag_1</code>, <code>crude_oil_lag_1</code>): truyền dẫn chậm 3–6 tháng — Spearman của Urê đạt <code>rho = -0.3375 (p = 2.3e-5)</code> và Gain nhảy từ <code>3.08% (h=1) → 9.97% (h=6)</code>, giúp <code>xgb_base</code> thắng Naive &amp; SARIMA ở h=4..6!</li>
              </ul>
            </div>
          </div>

          <div role="tabpanel" aria-labelledby="tab-xgb-comp" hidden="until-found">
            <div class="tabpanel-inner">
              <h3><code>xgb_competitor</code> — 20 đặc trưng (14 Base + 6 Biến Đối thủ Quốc tế)</h3>
              <p><strong>6 biến đối thủ bổ sung:</strong> <code>thai5_lag_1</code>, <code>india_parb_lag_1</code>, <code>pak5_lag_1</code>, <code>india_white_quote_missing_lag_1</code>, <code>spread_vn_thai_lag_1</code>, <code>spread_vn_india_lag_1</code>.</p>
              <ul>
                <li><strong>Xử lý NaN thông minh:</strong> Giữ nguyên <code>NaN</code> tự nhiên (19 dòng <code>india_parb</code> 2010–11, 1 dòng <code>pak5</code>) để XGBoost tự học nhánh rẽ mặc định tối ưu, không làm méo phân phối lịch sử.</li>
                <li><strong>Tầm quan trọng tăng theo chân trời:</strong> Tổng Gain của 6 biến đối thủ tăng từ <strong>24.52% (h=1)</strong> → <strong>25.96% (h=3)</strong> → <strong>39.29% (h=6)</strong>! Riêng cờ thiếu giá Ấn Độ nhảy từ <code>0% (h=1)</code> lên <strong><code>9.51% (h=6, Top 3 toàn mô hình)</code></strong>.</li>
                <li><strong>Thành tích:</strong> Giảm MAE cho XGBoost ở mọi h=1, 3, 6 và trở thành <strong>mô hình chính xác nhất ở h=5 (54.24) và h=6 (65.55 USD/t)</strong>.</li>
              </ul>
            </div>
          </div>

          <div role="tabpanel" aria-labelledby="tab-sarimax" hidden="until-found">
            <div class="tabpanel-inner">
              <h3><code>sarimax_exog</code> — Kiến trúc Tối giản 3 Biến Ngoại sinh Đối thủ</h3>
              <p><strong>3 biến exog duy nhất:</strong> <code>thai5_lag_1</code>, <code>pak5_lag_1</code>, <code>india_parb_lag_1</code> (chuẩn hóa bằng <code>SimpleImputer(median) + StandardScaler</code> fit độc lập trên Train).</p>
              <ul>
                <li><strong>Lý do không dùng 20 biến:</strong> 9/20 biến có <code>VIF &gt; 10</code> (thậm chí suy biến ma trận ∞); bản thân phần AR đã chứa trễ của y. Tập 3 đối thủ có <code>VIF</code> cực sạch (<strong>1.81 – 3.21</strong>).</li>
                <li><strong>Thiết kế đa chân trời Direct-Lag(h):</strong> Tại dòng τ của ma trận exog dùng giá đối thủ tại τ - h, nên toàn bộ h bước <code>get_forecast(steps=h)</code> chỉ dùng dữ liệu đã quan sát tại gốc <code>≤ o</code>.</li>
                <li><strong>Thành tích:</strong> Dẫn đầu toàn bảng ở cả <strong>h=1 (11.21 USD/t)</strong>, <strong>h=2 (23.17 USD/t)</strong> và <strong>h=3 (36.69 USD/t)</strong>.</li>
              </ul>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- SLIDE 5 -->
    <section id="slide-5" class="slide" data-slide="5">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 05 / 11</span>
          <h2>Proof 1: Nhân quả Granger &amp; Kiểm định Đa cộng tuyến <code>VIF</code></h2>
          <p class="slide-sub">Chứng minh giá đối thủ thực sự dẫn dắt giá VN &amp; lý do <code>sarimax_exog</code> chỉ chọn 3 biến ngoại sinh</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Chỉ vào 2 nửa biểu đồ Proof 1)</div>
        <ul>
          <li><strong>Bên trái (Granger):</strong> “Đường xanh lá của Pakistan nằm hoàn toàn dưới vạch đỏ <code>p = 0.05</code> ở <strong>cả 6/6 độ trễ</strong>; đường xanh dương của Thái Lan có ý nghĩa ở <strong>5/6 độ trễ</strong>. Điều này chứng minh trên chính dữ liệu Train 2010–2022 rằng biến động giá đối thủ đi trước giá Việt Nam.”</li>
          <li><strong>Bên phải (VIF):</strong> “Nếu đưa cả 20 biến vào SARIMAX tuyến tính, các biến trễ và chênh lệch <code>spread_vn_thai = y_lag_1 - thai5_lag_1</code> gây <strong>suy biến hạng ma trận (VIF → ∞)</strong>. Ngược lại, 3 biến đối thủ có <code>VIF</code> chỉ từ <strong>1.81 đến 3.21</strong> — cực kỳ ổn định cho ước lượng Kalman.”</li>
        </ul>
      </div>

      {_figure_card(charts["proof_granger_vif"], "Bằng chứng Thống kê: Nhân quả Granger (A) & Đa cộng tuyến VIF (B)", "Trái: pak5 (6/6 lag) và thai5 (5/6 lag) Granger-cause giá VN ở mức 5%. Phải: 3 biến SARIMAX sạch đa cộng tuyến (VIF < 3.21) so với tập 20 biến (9/20 biến VIF > 10).", "Biểu đồ kiểm định nhân quả Granger và chỉ số đa cộng tuyến VIF")}
    </section>

    <!-- SLIDE 6 -->
    <section id="slide-6" class="slide" data-slide="6">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 06 / 11</span>
          <h2>Proof 2: Thực nghiệm Bóc tách Biến (Ablation Study) trên XGBoost &amp; SARIMAX</h2>
          <p class="slide-sub">Trả lời câu hỏi phản biện: “Thêm biến chi phí hay spread vào SARIMAX có tốt hơn không?”</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Bảo vệ thiết kế tinh gọn trước hội đồng)</div>
        <ul>
          <li><strong>Với XGBoost (Panel A):</strong> “Khi giữ nguyên thuật toán và chỉ thêm 6 biến đối thủ, MAE giảm đồng loạt ở cả 3 chân trời: <strong>-20.2% ở h=1</strong>, <strong>-4.0% ở h=3</strong>, <strong>-2.8% ở h=6</strong>, trong khi tỷ trọng Gain nhóm đối thủ tăng lên <strong>39.3%</strong>.”</li>
          <li><strong>Với SARIMAX (Panel B):</strong> “Thực nghiệm 5 biến thể cho thấy thêm Urê/Dầu thô hoặc Spread vào SARIMAX đều làm <strong>xấu Train BIC ở cả h=1, 3, 6</strong> (do phạt thêm tham số tuyến tính dư thừa). Cấu hình <code>sarimax_competitors_3</code> đạt <strong>AIC tốt nhất mọi chân trời</strong> và <strong>BIC tốt nhất ở h=1 (-556.75)</strong>.”</li>
        </ul>
      </div>

      <div style="margin-bottom: 1.15rem;">
        {_figure_card(charts["proof_ablation"], "Thực nghiệm Bóc tách Biến trên XGBoost (A) và SARIMAX (B)", "XGBoost hưởng lợi nhất quán từ 6 biến đối thủ qua h=1, 3, 6; SARIMAX đạt cân bằng tối ưu giữa độ chính xác và độ phức tạp ở đúng 3 biến đối thủ.", "Biểu đồ thực nghiệm bóc tách biến trên XGBoost và SARIMAX")}
      </div>

      <div class="grid-2">
        {xgb_ab_table_html}
        {sarimax_ab_table_html}
      </div>
    </section>

    <!-- SLIDE 7 -->
    <section id="slide-7" class="slide" data-slide="7">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 07 / 11</span>
          <h2>Kết quả Ngắn hạn (<code>h = 1</code>): Khả năng Chống chịu Cú sốc 2023 vs Giai đoạn 2024–2025</h2>
          <p class="slide-sub">Tác động quyết định của biến ngoại sinh đối thủ khi thị trường biến động phi cấu trúc</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Giải thích vì sao có sự phân hóa 2023 vs 2024–2025)</div>
        <ul>
          <li><strong>Trong cú sốc 2023 (lệnh cấm gạo Ấn Độ):</strong> “Các mô hình chỉ nhìn lịch sử nội sinh như <code>xgb_base</code> bị bỡ ngỡ vì giá vượt đỉnh Train 580 USD/t (MAE 27.21), trong khi <code>sarimax_exog</code> bám giá Thái/Pakistan theo thời gian thực nên giữ lỗi chỉ <strong>14.06 USD/t</strong> (giảm 23% so với Naive).”</li>
          <li><strong>Giai đoạn bình thường hóa 2024–2025:</strong> “Khi thị trường ổn định trở lại, <code>xgb_competitor</code> đạt độ chính xác cao nhất <strong>8.41 USD/t (MAPE 1.88%)</strong> nhờ khai thác đồng thời cả mean-reversion và chi phí đầu vào.”</li>
        </ul>
      </div>

      <div class="grid-2" style="margin-bottom: 1.15rem;">
        {_figure_card(charts["fig1_h1"], "Giá Thực tế vs Dự báo 5 Mô hình tại h=1 (2023–2025)", "Đường sarimax_exog và xgb_competitor bám sát nhịp tăng sốc giữa năm 2023 và nhịp hạ nhiệt năm 2025.", "Biểu đồ so sánh giá thực tế và dự báo tại chân trời 1 tháng giai đoạn 2023-2025")}
        {_figure_card(charts["fig2_period"], "Phân tách Sai số theo Giai đoạn: Cú sốc 2023 vs 2024–2025", "Biến đối thủ tạo lá chắn chống sốc 2023 (sarimax_exog MAE 14.06), còn XGBoost tỏa sáng trong giai đoạn điều chỉnh 2024–2025 (8.41 USD/t).", "Biểu đồ so sánh sai số dự báo giữa năm 2023 và 2024-2025")}
      </div>
      {_figure_card(charts["fig4_imp"], "Tổng hợp Chỉ số h=1 & Độ quan trọng Đặc trưng", "Đối chiếu trực tiếp bảng sai số và đóng góp đặc trưng của nhóm biến nội sinh vs đối thủ quốc tế.", "Biểu đồ tổng hợp metrics và feature importance cho mô hình h=1")}
    </section>

    <!-- SLIDE 8 -->
    <section id="slide-8" class="slide" data-slide="8">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 08 / 11</span>
          <h2>Mở rộng Đa chân trời (<code>h = 1..6</code>): Điểm Chuyển giao Chiến lược SARIMAX → XGBoost</h2>
          <p class="slide-sub">Đường cong sai số theo chân trời và khuyến nghị kiến trúc vận hành kết hợp (Hybrid by Horizon)</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Điểm nhấn đóng góp kỹ thuật mới)</div>
        <ul>
          <li><strong>Quy luật chuyển giao rõ nét:</strong> “Biểu đồ đường cong sai số cho thấy một điểm cắt chiến lược tại <strong>tháng thứ 3–4</strong>: từ <code>h = 1..3</code>, <code>sarimax_exog</code> thắng tuyệt đối; nhưng từ <code>h = 4..6</code>, <code>xgb_competitor</code> và <code>xgb_base</code> vượt lên rất rõ (h=6: <strong>65.55 USD/t</strong> vs 72.57 của SARIMAX-Exog và 76.81 của Naive).”</li>
          <li><strong>Lý do bản chất:</strong> “ARIMA khi dự báo xa 4–6 bước sẽ dần hội tụ về đường thẳng trôi theo xu hướng cục bộ, còn Direct XGBoost ở từng chân trời biết kích hoạt <strong>trung bình trượt 6–12 tháng, Urê, spread VN–Ấn và cờ thiếu yết giá Ấn Độ</strong> để ước lượng biên điều chỉnh trung hạn.”</li>
        </ul>
      </div>

      <div class="grid-2" style="margin-bottom: 1.15rem;">
        {_figure_card(charts["mh1_error"], "Đường cong MAE, RMSE & MASE qua Chân trời h = 1..6", "sarimax_exog dẫn đầu h=1..3 (MASE 0.76–0.92); xgb_competitor và xgb_base dẫn đầu h=4..6 (MASE 0.83–0.90).", "Biểu đồ đường cong sai số theo chân trời dự báo 1 đến 6 tháng")}
        {_figure_card(charts["mh2_h3_h6"], "Quỹ đạo Thực tế vs Dự báo Trung hạn tại h=3 và h=6", "Ở h=6, xgb_competitor phản ứng linh hoạt hơn với nhịp điều chỉnh giảm 2024–2025 so với sarima đơn biến.", "Biểu đồ quỹ đạo dự báo thực tế tại chân trời 3 tháng và 6 tháng")}
      </div>

      {mh_table_html}
    </section>

    <!-- SLIDE 9 -->
    <section id="slide-9" class="slide" data-slide="9">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 09 / 11</span>
          <h2>So sánh 2 Cách Dự báo 3–6 Tháng: Trực tiếp (Direct) vs Đệ quy từ Dữ liệu Dự báo (Recursive)</h2>
          <p class="slide-sub">Huấn luyện từng chân trời riêng vs Cuộn 1 mô hình <code>h=1</code> qua <code>step = 1..6</code> bằng chính giá dự báo của bước trước</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Điểm mấu chốt khi so sánh 2 chiến lược)</div>
        <ul>
          <li><strong>Phát hiện bất ngờ #1 — Recursive thắng khi có mỏ neo đối thủ:</strong> “Trên <code>xgb_competitor</code>, cách học đệ quy từ giá dự báo giảm MAE xuống <strong>33.48 USD/t ở h=3 (-11.8%)</strong> và <strong>63.70 USD/t ở h=6 (RMSE 77.23 vs 86.88)</strong>! Lý do là chênh lệch giá Thái Lan/Ấn Độ hoạt động như lực kéo cân bằng ở mỗi bước lặp, không cho giá tự trôi vô định.”</li>
          <li><strong>Phát hiện bất ngờ #2 — Direct thắng ở mô hình nội sinh &amp; giai đoạn bình ổn:</strong> “Ngược lại, với <code>xgb_base</code> (không có đối thủ), Recursive tệ hơn <code>+9.4%</code> ở h=6 do tích tụ sai số. Và trong <strong>giai đoạn bình thường hóa 2024–2025</strong>, Direct lại chính xác hơn rõ rệt trên <code>xgb_competitor</code> tại h=5–6 (<strong>45.18 vs 51.27</strong>) vì nhìn thẳng được tín hiệu chi phí Urê và trung bình trượt 12 tháng.”</li>
        </ul>
      </div>

      <div class="grid-3" style="margin-bottom: 1.15rem;">
        <div class="kpi-card gold">
          <div class="kpi-title">h = 3 · xgb_competitor</div>
          <div class="kpi-val">33.48 vs 37.97</div>
          <div class="kpi-desc"><strong>Recursive thắng -11.82%</strong> (-4.49 USD/t) · <code>sarimax_exog</code> cũng giảm -8.29%</div>
        </div>
        <div class="kpi-card gold">
          <div class="kpi-title">h = 6 · xgb_competitor</div>
          <div class="kpi-val">63.70 vs 65.55</div>
          <div class="kpi-desc"><strong>Recursive thắng tổng thể</strong> (RMSE 77.23 vs 86.88), nhưng 2024–25 Direct thắng (45.18 vs 51.27)</div>
        </div>
        <div class="kpi-card teal">
          <div class="kpi-title">h = 6 · xgb_base (Nội sinh)</div>
          <div class="kpi-val">67.42 vs 73.78</div>
          <div class="kpi-desc"><strong>Direct thắng +9.44%</strong>: Thiếu biến đối thủ làm Recursive tích tụ sai số nhanh</div>
        </div>
      </div>

      <div class="grid-2" style="margin-bottom: 1.15rem;">
        {_figure_card(charts["mh4_dir_rec_err"], "So sánh MAE h=1..6 giữa Direct và Recursive (2023–2025)", "Recursive (đường đứt) vượt trội ở xgb_competitor và sarimax_exog; Direct (đường liền) vượt trội ở xgb_base.", "Biểu đồ so sánh sai số MAE qua chân trời 1 đến 6 tháng giữa Direct và Recursive")}
        {_figure_card(charts["mh5_dir_rec_fut"], "Quỹ đạo h=6 (2023–2025) & Triển vọng 2026: Direct vs Recursive", "Bên trái: Recursive bám sóng tăng cú sốc 2023 sát hơn; Direct bám đáy hạ nhiệt 2025 tốt hơn. Bên phải: Hai cách đồng thuận vùng 345–356 USD/tấn.", "Biểu đồ quỹ đạo dự báo Direct vs Recursive tại h=6 và 6 tháng đầu năm 2026")}
      </div>

      {dir_rec_table_html}
    </section>

    <!-- SLIDE 10 -->
    <section id="slide-10" class="slide" data-slide="10">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 10 / 11</span>
          <h2>Dự báo Tương lai 6 Tháng (<code>2026-01..2026-06</code>) &amp; Quản trị Bất định 95%</h2>
          <p class="slide-sub">Xuất phát từ gốc <code>2025-12</code> (giá thực tế <code>351.91 USD/tấn</code>) bằng thông tin hoàn toàn nhân quả</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Đọc kết quả dự báo &amp; Khoảng tin cậy cho người ra quyết định)</div>
        <ul>
          <li><strong>Kịch bản giá nửa đầu 2026:</strong> “Cả Direct lẫn Recursive đều đồng thuận giá gạo VN 5% tấm dao động đi ngang quanh vùng <strong>345–356 USD/tấn</strong> trong nửa đầu 2026 (<code>xgb_competitor</code> 2026-06: Direct <strong>355.40</strong> vs Recursive <strong>354.53 USD/t</strong>; <code>sarimax_exog</code>: Direct 346.25 vs Recursive 353.32).”</li>
          <li><strong>Lưu ý minh bạch về khoảng tin cậy:</strong> “Ở h=6, dải thực nghiệm 95% của <code>xgb_competitor</code> là <code>185.1–525.7</code> (Direct) và gọn hơn ở Recursive <code>203.2–505.9 USD/t</code> nhờ RMSE 2023–2025 thấp hơn (77.23 vs 86.88).”</li>
        </ul>
      </div>

      <div style="margin-bottom: 1.15rem;">
        {_figure_card(charts["mh3_future"], "Dự báo Tương lai 6 Tháng 2026-01..2026-06 & Dải Tin cậy 95%", "Giá giữ nhịp ổn định quanh vùng 345–356 USD/tấn trong H1/2026; dải 95% mở rộng theo căn bậc hai của chân trời dự báo.", "Biểu đồ dự báo tương lai 6 tháng đầu năm 2026 kèm khoảng tin cậy 95%")}
      </div>

      {future_table_html}
    </section>

    <!-- SLIDE 11 -->
    <section id="slide-11" class="slide" data-slide="11">
      <div class="slide-header">
        <div>
          <span class="slide-num">Phần 11 / 11</span>
          <h2>Kiểm toán Chống rò rỉ <code>DQ19</code> &amp; Chuẩn bị Hỏi – Đáp Phản biện</h2>
          <p class="slide-sub">Chứng nhận toàn vẹn nhân quả trên cả pipeline 1-step và multi-horizon (<code>PASS 100%</code>)</p>
        </div>
      </div>

      <div class="talking-points">
        <div class="tp-label">Ý dẫn thuyết trình (Chốt hạ về độ tin cậy khoa học)</div>
        <p>“Để khẳng định kết quả không đến từ ‘ăn gian dữ liệu tương lai’, chúng tôi chạy kiểm định phản chứng: thay đổi đột ngột giá tháng <code>2023-07</code> thành <code>9999.0 USD/t</code> và kiểm tra toàn bộ dự báo có gốc trước <code>2023-07</code>. Kết quả sai khác bằng <strong>0.0 tuyệt đối</strong> ở cả h=1, h=3 và h=6.”</p>
      </div>

      <div class="grid-3" style="margin-bottom: 1.25rem;">
        <div class="kpi-card teal">
          <div class="kpi-title">TimeSeriesSplit Gap</div>
          <div class="kpi-val">gap = h - 1</div>
          <div class="kpi-desc">Xác nhận <code>leakage_free = true</code> ở h=1 (gap=0), h=3 (gap=2), h=6 (gap=5).</div>
        </div>
        <div class="kpi-card teal">
          <div class="kpi-title">Đóng băng Tham số SARIMAX</div>
          <div class="kpi-val">drift = 0.0</div>
          <div class="kpi-desc"><code>SARIMAX.filter(frozen_params)</code> đảm bảo không tái ước lượng hệ số trên tập Test.</div>
        </div>
        <div class="kpi-card teal">
          <div class="kpi-title">Phản chứng 2023-07 = 9999</div>
          <div class="kpi-val">diff = 0.0</div>
          <div class="kpi-desc">7 dòng (h=1), 9 dòng (h=3), 12 dòng (h=6) trước 2023-07 bất biến 100%; các dòng sau đó phản ứng đúng hướng.</div>
        </div>
      </div>

      <h3 style="margin: 0 0 0.75rem;">Câu hỏi Phản biện Thường gặp (Bấm để mở câu trả lời ngắn gọn)</h3>
      <details class="qa" open>
        <summary>1. Tại sao MAPE h=6 lên tới ~13% — liệu kết quả này có đủ tốt để dùng?</summary>
        <p>Giá gạo xuất khẩu thế giới năm 2023–2025 trải qua cú sốc chính sách lớn nhất 15 năm (lệnh cấm xuất khẩu của Ấn Độ, tăng +35% rồi giảm lại về ~352 USD/t). Với dự báo 6 tháng không biết trước chính sách tương lai, mọi mô hình chiến thắng Random Walk đáng kể (<code>MASE = 0.8534</code>, cải thiện gần 15% MAE) đều là kết quả thực chứng mạnh mẽ và có giá trị tham khảo định hướng.</p>
      </details>
      <details class="qa">
        <summary>2. Tại sao không dùng một mô hình duy nhất cho cả 6 chân trời thay vì chia SARIMAX (h=1..3) và XGBoost (h=4..6)?</summary>
        <p>Hai họ mô hình có thiên vị quy nạp bổ sung cho nhau: SARIMAX-Exog dùng bộ lọc Kalman nhạy tức thời với cú sốc giá đối thủ ở ngắn hạn (1–3 tháng), trong khi Direct XGBoost nắm bắt tốt quan hệ phi tuyến của chi phí Urê, trung bình trượt dài và cờ chính sách ở trung hạn (4–6 tháng). Đây là thực tiễn chuẩn trong vận hành dự báo đa chân trời.</p>
      </details>
      <details class="qa">
        <summary>3. Tại sao biến cờ thiếu giá gạo trắng Ấn Độ (<code>india_white_quote_missing</code>) có Gain = 0% ở h=1 nhưng vẫn giữ lại?</summary>
        <p>Trên chân trời ngắn h=1, tương quan tuyến tính của cờ nhị phân với biến động 1 tháng yếu (<code>r = 0.0156</code>) nên cây chính quy hóa ưu tiên biến liên tục như <code>pak5</code> và <code>spread_vn_thai</code>. Nhưng khi mở rộng lên h=3 và h=6, tương quan vọt lên <code>r = 0.3015 (p = 0.00017)</code> và biến cờ này vươn lên <strong>Top 3 Gain toàn mô hình (9.51%)</strong>.</p>
      </details>
    </section>
  </main>

  <!-- Light-Dismiss Modal Dialog for Chart Zoom -->
  <dialog id="chartLightbox" closedby="any" aria-labelledby="lightboxTitle">
    <div class="dlg-head">
      <h3 id="lightboxTitle">Chi tiết Biểu đồ</h3>
      <form method="dialog">
        <button type="submit" class="btn" aria-label="Đóng hộp thoại phóng to">Đóng (Esc)</button>
      </form>
    </div>
    <div class="dlg-body">
      <img id="lightboxImg" src="" alt="" />
      <p id="lightboxCap" class="dlg-cap"></p>
    </div>
  </dialog>

  <script>
    (() => {{
      const slides = Array.from(document.querySelectorAll('.slide'));
      const btnSlideMode = document.getElementById('btnSlideMode');
      const btnToggleNotes = document.getElementById('btnToggleNotes');
      const btnPrev = document.getElementById('btnPrev');
      const btnNext = document.getElementById('btnNext');
      const btnPrint = document.getElementById('btnPrint');
      const slideCounter = document.getElementById('slideCounter');
      let currentSlide = 0;

      function updateSlideUI() {{
        slides.forEach((s, i) => s.classList.toggle('active-slide', i === currentSlide));
        slideCounter.textContent = `${{String(currentSlide + 1).padStart(2, '0')}} / ${{String(slides.length).padStart(2, '0')}}`;
        btnPrev.disabled = currentSlide === 0;
        btnNext.disabled = currentSlide === slides.length - 1;
      }}

      function toggleSlideMode(forceState) {{
        const active = typeof forceState === 'boolean' ? forceState : !document.body.classList.contains('slide-mode');
        document.body.classList.toggle('slide-mode', active);
        btnSlideMode.setAttribute('aria-pressed', String(active));
        updateSlideUI();
        if (active) window.scrollTo({{ top: 0, behavior: 'instant' }});
      }}

      function toggleNotes() {{
        const hidden = document.body.classList.toggle('hide-notes');
        btnToggleNotes.setAttribute('aria-pressed', String(!hidden));
      }}

      btnSlideMode.addEventListener('click', () => toggleSlideMode());
      btnToggleNotes.addEventListener('click', toggleNotes);
      btnPrev.addEventListener('click', () => {{
        if (currentSlide > 0) {{ currentSlide--; updateSlideUI(); }}
      }});
      btnNext.addEventListener('click', () => {{
        if (currentSlide < slides.length - 1) {{ currentSlide++; updateSlideUI(); }}
      }});
      btnPrint.addEventListener('click', () => window.print());

      document.addEventListener('keydown', (e) => {{
        if (e.target.closest('dialog') || ['INPUT', 'TEXTAREA'].includes(e.target.tagName)) return;
        if (e.key === 'p' || e.key === 'P') {{
          e.preventDefault();
          toggleSlideMode();
        }} else if (e.key === 'n' || e.key === 'N') {{
          e.preventDefault();
          toggleNotes();
        }} else if (document.body.classList.contains('slide-mode')) {{
          if (e.key === 'ArrowRight' || e.key === 'PageDown') {{
            e.preventDefault();
            if (currentSlide < slides.length - 1) {{ currentSlide++; updateSlideUI(); }}
          }} else if (e.key === 'ArrowLeft' || e.key === 'PageUp') {{
            e.preventDefault();
            if (currentSlide > 0) {{ currentSlide--; updateSlideUI(); }}
          }} else if (e.key === 'Home') {{
            e.preventDefault();
            currentSlide = 0; updateSlideUI();
          }} else if (e.key === 'End') {{
            e.preventDefault();
            currentSlide = slides.length - 1; updateSlideUI();
          }}
        }}
      }});

      // Accessible Tabs with hidden="until-found", beforematch, and focusgroup fallback
      const tablist = document.querySelector('.tablist[focusgroup]');
      const tabs = Array.from(tablist.querySelectorAll('[role="tab"]'));
      const panels = Array.from(document.querySelectorAll('[role="tabpanel"]'));

      function selectTab(targetTab, moveFocus = false) {{
        tabs.forEach((tab, idx) => {{
          const isSelected = tab === targetTab;
          tab.ariaSelected = String(isSelected);
          tab.toggleAttribute('focusgroupstart', isSelected);
          const panel = panels[idx];
          if (isSelected) {{
            panel.hidden = false;
            panel.setAttribute('tabindex', '0');
          }} else {{
            panel.hidden = 'until-found';
            panel.removeAttribute('tabindex');
          }}
        }});
        targetTab.scrollIntoView({{ block: 'nearest', inline: 'nearest' }});
        if (moveFocus) targetTab.focus();
      }}

      tabs.forEach((tab) => {{
        tab.addEventListener('click', () => selectTab(tab, false));
        tab.addEventListener('focus', () => selectTab(tab, false));
        // Keyboard navigation fallback for browsers without native focusgroup
        tab.addEventListener('keydown', (e) => {{
          if (Object.hasOwn(HTMLElement.prototype, 'focusGroup')) return;
          const idx = tabs.indexOf(tab);
          if (e.key === 'ArrowRight') {{
            e.preventDefault();
            selectTab(tabs[(idx + 1) % tabs.length], true);
          }} else if (e.key === 'ArrowLeft') {{
            e.preventDefault();
            selectTab(tabs[(idx - 1 + tabs.length) % tabs.length], true);
          }} else if (e.key === 'Home') {{
            e.preventDefault();
            selectTab(tabs[0], true);
          }} else if (e.key === 'End') {{
            e.preventDefault();
            selectTab(tabs[tabs.length - 1], true);
          }}
        }});
      }});

      panels.forEach((panel, idx) => {{
        panel.addEventListener('beforematch', () => selectTab(tabs[idx], false));
      }});

      // Light-Dismiss Modal Dialog for Chart Zoom
      const dialog = document.getElementById('chartLightbox');
      const dlgImg = document.getElementById('lightboxImg');
      const dlgTitle = document.getElementById('lightboxTitle');
      const dlgCap = document.getElementById('lightboxCap');

      document.querySelectorAll('.chart-trigger').forEach((btn) => {{
        btn.addEventListener('click', () => {{
          const img = btn.querySelector('img');
          dlgImg.src = img.src;
          dlgImg.alt = img.alt;
          dlgTitle.textContent = btn.dataset.title || 'Biểu đồ';
          dlgCap.textContent = btn.dataset.caption || '';
          dialog.showModal();
        }});
      }});

      // Mandatory fallback for browsers without closedby="any"
      if (!('closedBy' in HTMLDialogElement.prototype)) {{
        dialog.addEventListener('click', (event) => {{
          if (event.target !== dialog) return;
          const rect = dialog.getBoundingClientRect();
          const isDialogContent = (
            rect.top <= event.clientY &&
            event.clientY <= rect.top + rect.height &&
            rect.left <= event.clientX &&
            event.clientX <= rect.left + rect.width
          );
          if (isDialogContent) return;
          dialog.close();
        }});
      }}
    }})();
  </script>
</body>
</html>
"""


def main() -> None:
    granger_df = pd.read_csv(PROOFS_DIR / "granger_causality_train.csv")
    vif_df = pd.read_csv(PROOFS_DIR / "multicollinearity_vif_train.csv")
    sarimax_ab = pd.read_csv(PROOFS_DIR / "sarimax_feature_ablation.csv")
    mh_df = pd.read_csv(MULTI_DIR / "multi_horizon_metrics.csv")
    future_df = pd.read_csv(MULTI_DIR / "future_forecast_2026_h1_h6.csv")
    comp_df = pd.read_csv(MULTI_DIR / "direct_vs_recursive_comparison.csv")

    p_granger_vif = PROOFS_DIR / "fig_proof_granger_vif.png"
    p_ablation = PROOFS_DIR / "fig_proof_ablation_horizon.png"
    generate_granger_vif_chart(granger_df, vif_df, p_granger_vif)
    generate_ablation_chart(mh_df, sarimax_ab, p_ablation)

    charts = {
        "proof_granger_vif": _img_b64("exports/forecast/feature_proofs/fig_proof_granger_vif.png"),
        "proof_ablation": _img_b64("exports/forecast/feature_proofs/fig_proof_ablation_horizon.png"),
        "missing_heatmap": _img_b64("exports/forecast/wb_usda_audit/missing_inventory_heatmap.png"),
        "wb_vs_usda": _img_b64("exports/forecast/summary/fig0_wb_vs_usda_2010_2025_zoom.png"),
        "eda_ts": _img_b64("exports/forecast/eda/fig1_target_timeseries.png"),
        "eda_decomp": _img_b64("exports/forecast/eda/fig2_seasonal_decompose_train.png"),
        "eda_acf": _img_b64("exports/forecast/eda/fig3_acf_pacf_train.png"),
        "fig1_h1": _img_b64("exports/forecast/summary/fig1_actual_vs_predicted_2023_2025.png"),
        "fig2_period": _img_b64("exports/forecast/summary/fig2_actual_vs_predicted_by_period.png"),
        "fig4_imp": _img_b64("exports/forecast/summary/fig4_metrics_and_feature_importance.png"),
        "mh1_error": _img_b64("exports/forecast/multi_horizon/fig_mh1_error_by_horizon.png"),
        "mh2_h3_h6": _img_b64("exports/forecast/multi_horizon/fig_mh2_actual_vs_pred_h3_h6.png"),
        "mh3_future": _img_b64("exports/forecast/multi_horizon/fig_mh3_future_forecast_2026_h1_h6.png"),
        "mh4_dir_rec_err": _img_b64("exports/forecast/multi_horizon/fig_mh4_direct_vs_recursive_error.png"),
        "mh5_dir_rec_fut": _img_b64("exports/forecast/multi_horizon/fig_mh5_direct_vs_recursive_h6_and_2026.png"),
    }

    html_doc = build_html(charts, sarimax_ab, mh_df, future_df, comp_df)
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_HTML.write_text(html_doc, encoding="utf-8")

    summary = {
        "output_html": str(OUTPUT_HTML),
        "html_bytes": OUTPUT_HTML.stat().st_size,
        "charts_embedded": len(charts),
        "proof_charts": [str(p_granger_vif), str(p_ablation)],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
