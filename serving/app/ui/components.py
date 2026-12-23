"""Thành phần giao diện dùng chung, bảng màu Emerald Teal / Harvest Gold và định dạng số."""
from __future__ import annotations

import math
import textwrap
from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from ui.error_boundary import safe_section

PALETTE = {
    "teal": "#0F6B5E",
    "forest": "#0B4F46",
    "gold": "#D97706",
    "blue": "#2563EB",
    "coral": "#DC2626",
    "purple": "#7C3AED",
    "slate": "#64748B",
    "mint": "#14B8A6",
    "amber": "#F59E0B",
}

COLORWAY = [
    PALETTE["teal"],
    PALETTE["gold"],
    PALETTE["blue"],
    PALETTE["coral"],
    PALETTE["purple"],
    PALETTE["mint"],
    PALETTE["slate"],
]

MODEL_COLORS = {
    "naive": "#94A3B8",
    "sarima": "#2563EB",
    "xgb_base": "#F59E0B",
    "xgb_competitor": "#7C3AED",
    "sarimax_exog": "#0F6B5E",
}


def fmt_num(value: Any, decimals: int = 1, suffix: str = "") -> str:
    """Định dạng số dễ đọc; trả về '—' nếu NULL/NaN."""
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "—"
    try:
        num = float(value)
    except (TypeError, ValueError):
        return "—"
    if not math.isfinite(num):
        return "—"
    formatted = f"{num:,.{decimals}f}"
    return f"{formatted}{suffix}"


def _wrap_plotly_title(title: str, max_chars: int = 64) -> tuple[str, int]:
    """Ngắt dòng tiêu đề Plotly theo từ để không tràn ngang hay đè lên modebar/plot."""
    cleaned = " ".join(title.split())
    if not cleaned:
        return "", 0
    lines = textwrap.wrap(
        cleaned,
        width=max_chars,
        break_long_words=False,
        break_on_hyphens=False,
    )
    if not lines:
        return cleaned, 1
    return "<br>".join(lines), len(lines)


def style_plotly(
    fig: go.Figure,
    title: str | None = None,
    yaxis_title: str | None = None,
    xaxis_title: str | None = None,
    height: int = 420,
    hovermode: str = "x unified",
    *,
    show_legend: bool | None = None,
    legend_position: str = "bottom",
    legend_y: float | None = None,
    title_max_chars: int = 64,
    right_margin: int = 28,
    extra_top_margin: int = 0,
) -> go.Figure:
    """Áp dụng giao diện Plotly thống nhất với tiêu đề nằm trong figure không đè biểu đồ/legend."""
    if show_legend is not None:
        has_legend = bool(show_legend)
    elif getattr(fig.layout, "showlegend", None) is False:
        has_legend = False
    else:
        has_legend = len(fig.data) > 1

    wrapped_title = ""
    n_lines = 0
    if title:
        wrapped_title, n_lines = _wrap_plotly_title(title, max_chars=title_max_chars)

    if wrapped_title:
        title_cfg: dict[str, Any] | None = dict(
            text=wrapped_title,
            x=0.01,
            xref="container",
            y=0.97,
            yref="container",
            xanchor="left",
            yanchor="top",
            font=dict(size=14, color="#0F172A"),
        )
        if has_legend and legend_position == "top":
            top_margin = 92 + 22 * (n_lines - 1) + extra_top_margin
        else:
            top_margin = 62 + 22 * (n_lines - 1) + extra_top_margin
    else:
        title_cfg = None
        top_margin = (52 if (has_legend and legend_position == "top") else 28) + extra_top_margin

    if legend_position == "top":
        legend_cfg = dict(
            orientation="h",
            title_text=None,
            yanchor="bottom",
            y=1.02 if legend_y is None else legend_y,
            xanchor="left",
            x=0.0,
            font=dict(size=11),
        )
        bottom_margin = 48
    else:
        default_y = -0.22 if xaxis_title else -0.16
        legend_cfg = dict(
            orientation="h",
            title_text=None,
            yanchor="top",
            y=default_y if legend_y is None else legend_y,
            xanchor="left",
            x=0.0,
            font=dict(size=11),
        )
        bottom_margin = 76 if has_legend else 48

    fig.update_layout(
        title=title_cfg,
        height=height,
        colorway=COLORWAY,
        plot_bgcolor="#FFFFFF",
        paper_bgcolor="#FFFFFF",
        hovermode=hovermode,
        showlegend=has_legend,
        margin=dict(l=48, r=right_margin, t=top_margin, b=bottom_margin, autoexpand=True),
        legend=legend_cfg,
        font=dict(family="sans-serif", size=12, color="#1E293B"),
        xaxis=dict(
            title=dict(text=xaxis_title, standoff=10) if xaxis_title else None,
            automargin=True,
            showgrid=False,
            linecolor="#CBD5E1",
            zeroline=False,
        ),
        yaxis=dict(
            title=dict(text=yaxis_title, standoff=10) if yaxis_title else None,
            automargin=True,
            gridcolor="#E2E8F0",
            zerolinecolor="#CBD5E1",
        ),
    )
    return fig


def render_plotly_chart(
    fig: go.Figure,
    title: str | None = None,
    yaxis_title: str | None = None,
    xaxis_title: str | None = None,
    height: int = 420,
    hovermode: str = "x unified",
    *,
    show_legend: bool | None = None,
    legend_position: str = "bottom",
    legend_y: float | None = None,
    title_max_chars: int = 64,
    right_margin: int = 28,
    extra_top_margin: int = 0,
    key: str | None = None,
) -> None:
    """Render biểu đồ Plotly có tiêu đề bên trong figure và cô lập lỗi theo từng biểu đồ."""
    with safe_section(f"chart:{title or 'plotly'}"):
        style_plotly(
            fig,
            title=title,
            yaxis_title=yaxis_title,
            xaxis_title=xaxis_title,
            height=height,
            hovermode=hovermode,
            show_legend=show_legend,
            legend_position=legend_position,
            legend_y=legend_y,
            title_max_chars=title_max_chars,
            right_margin=right_margin,
            extra_top_margin=extra_top_margin,
        )
        st.plotly_chart(
            fig,
            use_container_width=True,
            config={"displaylogo": False, "responsive": True},
            key=key,
        )


def render_download_csv(
    df: pd.DataFrame,
    filename: str,
    label: str = "Tải CSV (UTF-8)",
    key: str | None = None,
) -> None:
    """Hiển thị nút tải CSV UTF-8-SIG tương thích tiếng Việt trên Excel."""
    if df is None or df.empty:
        return
    csv_bytes = df.to_csv(index=False).encode("utf-8-sig")
    st.download_button(
        label=label,
        data=csv_bytes,
        file_name=filename,
        mime="text/csv",
        key=key,
    )


def render_guardrail_note(text: str) -> None:
    """Hiển thị ghi chú quy chuẩn phân tích (Gold Guardrail)."""
    st.caption(f"Quy chuẩn dữ liệu: {text}")


def render_empty_notice(message: str = "Không có dữ liệu phù hợp với bộ lọc hiện tại.") -> None:
    """Thông báo trạng thái rỗng gọn gàng."""
    st.info(message)


def hex_to_rgba(hex_color: str, alpha: float = 0.16) -> str:
    """Chuyển mã màu hex sang rgba() cho dải khoảng tin cậy Plotly."""
    h = hex_color.lstrip("#")
    r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha})"
