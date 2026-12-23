"""Thành phần giao diện dùng chung, bảng màu Emerald Teal / Harvest Gold và định dạng số."""
from __future__ import annotations

import math
from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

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


def style_plotly(
    fig: go.Figure,
    title: str | None = None,
    yaxis_title: str | None = None,
    xaxis_title: str | None = None,
    height: int = 400,
    hovermode: str = "x unified",
) -> go.Figure:
    """Áp dụng giao diện Plotly thống nhất, sáng và dễ đọc."""
    fig.update_layout(
        title=dict(text=title, x=0.0, font=dict(size=15, color="#0F172A")) if title else None,
        height=height,
        colorway=COLORWAY,
        plot_bgcolor="#FFFFFF",
        paper_bgcolor="#FFFFFF",
        hovermode=hovermode,
        margin=dict(l=40, r=24, t=56 if title else 32, b=40),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0.0),
        font=dict(family="sans-serif", size=12, color="#1E293B"),
    )
    fig.update_xaxes(
        title_text=xaxis_title,
        showgrid=False,
        linecolor="#CBD5E1",
        zeroline=False,
    )
    fig.update_yaxes(
        title_text=yaxis_title,
        gridcolor="#E2E8F0",
        zerolinecolor="#CBD5E1",
    )
    return fig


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
