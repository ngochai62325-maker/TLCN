"""Chuẩn hóa nhãn tiếng Việt, mã quốc gia, kỳ tham chiếu USDA, thị trường VN và lọc giai đoạn.

Lưu ý kiến trúc: module này thuần Python, TUYỆT ĐỐI KHÔNG import `streamlit` hoặc `ui`.
"""
from __future__ import annotations

from collections.abc import Sequence
import re
from typing import Any

import pandas as pd

# Mã tổng hợp FAO M49 `159` ("China") gộp chung cả Trung Quốc đại lục (`156`),
# Đài Loan (`158`) và Hồng Kông (`344`). Khi lọc `is_country_scope = TRUE` phải loại
# mã `159` để tránh đếm trùng ~208 triệu tấn sản lượng năm 2023.
FAO_COMPOSITE_EXCLUDE_CODES: frozenset[str] = frozenset({"159"})

COUNTRY_VI_OVERRIDES: dict[str, str] = {
    "012": "Algeria",
    "024": "Angola",
    "036": "Úc",
    "050": "Bangladesh",
    "068": "Bolivia",
    "076": "Brazil",
    "104": "Myanmar",
    "116": "Campuchia",
    "120": "Cameroon",
    "124": "Canada",
    "140": "CH Trung Phi",
    "144": "Sri Lanka",
    "156": "Trung Quốc",
    "158": "Đài Loan (Trung Quốc)",
    "170": "Colombia",
    "180": "CHDC Congo",
    "192": "Cuba",
    "214": "CH Dominica",
    "242": "Fiji",
    "250": "Pháp",
    "276": "Đức",
    "288": "Ghana",
    "332": "Haiti",
    "344": "Hồng Kông (Trung Quốc)",
    "356": "Ấn Độ",
    "360": "Indonesia",
    "364": "Iran",
    "368": "Iraq",
    "380": "Ý",
    "384": "Bờ Biển Ngà",
    "392": "Nhật Bản",
    "408": "Triều Tiên",
    "410": "Hàn Quốc",
    "418": "Lào",
    "458": "Malaysia",
    "508": "Mozambique",
    "524": "Nepal",
    "528": "Hà Lan",
    "566": "Nigeria",
    "586": "Pakistan",
    "598": "Papua New Guinea",
    "604": "Peru",
    "608": "Philippines",
    "626": "Đông Timor",
    "643": "Nga",
    "682": "Ả Rập Xê Út",
    "686": "Senegal",
    "702": "Singapore",
    "704": "Việt Nam",
    "710": "Nam Phi",
    "724": "Tây Ban Nha",
    "764": "Thái Lan",
    "768": "Togo",
    "784": "UAE",
    "818": "Ai Cập",
    "826": "Anh",
    "834": "Tanzania",
    "840": "Hoa Kỳ",
    "862": "Venezuela",
}

_UN_SUFFIX_RE = re.compile(
    r"\s*\((?:Plurinational State of|Islamic Republic of|Bolivarian Republic of)\)\s*$",
    re.IGNORECASE,
)

USDA_COMMODITY_CLASS_VI: dict[str, str] = {
    "5-PERCENT BROKEN": "Gạo 5% tấm",
    "5-PERCENT DOUBLE WATER POLISHED": "Gạo 5% tấm đánh bóng 2 lần",
    "5-PERCENT PARBOILED": "Gạo 5% đồ",
    "10-PERCENT BROKEN": "Gạo 10% tấm",
    "15-PERCENT BROKEN": "Gạo 15% tấm",
    "20-PERCENT BROKEN": "Gạo 20% tấm",
    "25-PERCENT BROKEN": "Gạo 25% tấm",
    "35-PERCENT BROKEN": "Gạo 35% tấm",
    "100-PERCENT BROKEN": "Gạo 100% tấm",
    "100-PERCENT GRADE B": "Gạo 100% loại B",
    "A.1 SPECIAL": "Gạo A1 đặc biệt",
    "A.1 SUPER": "Gạo A1 siêu hạng",
    "FRAGRANT WHITE RICE": "Gạo thơm hạt dài",
    "JASMINE (AROMATIC)": "Gạo thơm Jasmine",
    "PUSA BASMATI": "Gạo Pusa Basmati",
    "SUPER KERNAL BASMATI": "Gạo Super Kernel Basmati",
}

USDA_MONTH_ORDER: dict[str, int] = {
    "JANUARY": 1,
    "FEBRUARY": 2,
    "MARCH": 3,
    "APRIL": 4,
    "MAY": 5,
    "JUNE": 6,
    "JULY": 7,
    "AUGUST": 8,
    "SEPTEMBER": 9,
    "OCTOBER": 10,
    "NOVEMBER": 11,
    "DECEMBER": 12,
}

VN_MARKET_CANONICAL_MAP: dict[str, str] = {
    "hậu giang": "Hậu Giang",
}

VN_QUOTE_MIN_VALID_VND_KG: float = 2000.0

WB_UNIT_VI: dict[str, str] = {
    "USD/tonne": "USD/tấn",
    "USD/mt": "USD/tấn",
    "USD/t": "USD/tấn",
    "USD/bbl": "USD/thùng",
    "hectare": "ha",
    "tonne": "tấn",
    "tonne/hectare": "tấn/ha",
    "fraction": "tỷ lệ",
}

PI_METHOD_VI: dict[str, str] = {
    "analytical_95": "Giải tích 95%",
    "conformal_95": "Conformal 95%",
    "empirical_95": "Thực nghiệm 95%",
}

WINNER_VI: dict[str, str] = {
    "direct": "Trực tiếp",
    "recursive": "Đệ quy",
    "tie": "Hòa",
}

MODEL_LABELS_VI: dict[str, str] = {
    "naive": "Naive (Baseline)",
    "sarima": "SARIMA",
    "xgb_base": "XGBoost Cơ bản",
    "xgb_competitor": "XGBoost Đối thủ",
    "sarimax_exog": "SARIMAX Ngoại sinh",
}

EVAL_PERIOD_RANGES: dict[str, tuple[int, int]] = {
    "2023": (202301, 202312),
    "2024-2025": (202401, 202512),
    "2023-2025": (202301, 202512),
}


def localize_country_name(code: Any, fallback_name: Any) -> str:
    """Chuẩn hóa tên quốc gia/đối tác sang tiếng Việt dựa theo mã M49."""
    code_str = str(code).strip() if code is not None else ""
    if code_str in COUNTRY_VI_OVERRIDES:
        return COUNTRY_VI_OVERRIDES[code_str]
    if code_str.isdigit() and code_str.zfill(3) in COUNTRY_VI_OVERRIDES:
        return COUNTRY_VI_OVERRIDES[code_str.zfill(3)]
    fallback = "" if fallback_name is None or (isinstance(fallback_name, float) and pd.isna(fallback_name)) else str(fallback_name).strip()
    return _UN_SUFFIX_RE.sub("", fallback).strip()


def localize_usda_commodity_class(raw_class: Any, current_vi: Any = None) -> str:
    """Việt hóa đầy đủ 16 chủng loại gạo xuất khẩu trong bảng USDA FOB."""
    key = str(raw_class).strip().upper() if raw_class is not None else ""
    if key in USDA_COMMODITY_CLASS_VI:
        return USDA_COMMODITY_CLASS_VI[key]
    if current_vi is not None and not (isinstance(current_vi, float) and pd.isna(current_vi)):
        return str(current_vi).strip()
    return str(raw_class or "").strip()


def localize_unit(unit: Any) -> str:
    """Chuyển đổi đơn vị tiếng Anh sang chuẩn tiếng Việt thống nhất."""
    if unit is None or (isinstance(unit, float) and pd.isna(unit)):
        return ""
    u = str(unit).strip()
    return WB_UNIT_VI.get(u, u)


def localize_pi_method(method: Any) -> str:
    """Dịch nhãn phương pháp tính khoảng tin cậy 95%."""
    if method is None or (isinstance(method, float) and pd.isna(method)):
        return "—"
    m = str(method).strip()
    return PI_METHOD_VI.get(m, m)


def localize_winner(winner: Any) -> str:
    """Dịch nhãn chiến lược chiến thắng trong đối chiếu Direct vs Recursive."""
    if winner is None or (isinstance(winner, float) and pd.isna(winner)):
        return "—"
    w = str(winner).strip().lower()
    return WINNER_VI.get(w, str(winner))


def localize_model_name(model_name: Any, fallback_label: Any = None) -> str:
    """Chuyển mã kỹ thuật mô hình sang tên hiển thị tiếng Việt."""
    m = str(model_name or "").strip()
    if m in MODEL_LABELS_VI:
        return MODEL_LABELS_VI[m]
    if fallback_label is not None and not (isinstance(fallback_label, float) and pd.isna(fallback_label)):
        return str(fallback_label).strip()
    return m


def format_month_key(month_key: Any) -> str:
    """Chuyển mã tháng YYYYMM (vd: 201001) sang định dạng MM/YYYY (01/2010)."""
    if month_key is None or (isinstance(month_key, float) and pd.isna(month_key)):
        return "—"
    raw = str(int(month_key))
    if len(raw) == 6 and raw.isdigit():
        return f"{raw[4:6]}/{raw[:4]}"
    return str(month_key)


def filter_predictions_by_eval_period(df: pd.DataFrame, eval_period: str) -> pd.DataFrame:
    """Lọc bảng dự báo 1-bước đồng bộ theo `eval_period` (`2023`, `2024-2025`, `2023-2025`)."""
    if df.empty or eval_period not in EVAL_PERIOD_RANGES or "month_key" not in df.columns:
        return df.copy()
    lo, hi = EVAL_PERIOD_RANGES[eval_period]
    mk = pd.to_numeric(df["month_key"], errors="coerce")
    return df[(mk >= lo) & (mk <= hi)].copy()


def _pick_canonical_label(variants: list[str], counts: dict[str, int] | None = None) -> str:
    if not variants:
        return ""
    norm = variants[0].strip().lower()
    if norm in VN_MARKET_CANONICAL_MAP:
        return VN_MARKET_CANONICAL_MAP[norm]
    if counts:
        return max(variants, key=lambda v: (counts.get(v, 0), v))
    return sorted(variants)[0]


def build_vn_market_variants(
    raw_markets: Sequence[str],
    counts: dict[str, int] | None = None,
) -> tuple[list[str], dict[str, list[str]]]:
    """Gom tên tỉnh/thị trường chỉ khác chữ hoa/thường (vd: `Hậu GIang` + `Hậu Giang`).

    Trả về `(danh_sách_tên_chuẩn_đã_sort, {tên_chuẩn: [các_biến_thể_gốc...]})`.
    """
    grouped: dict[str, list[str]] = {}
    for raw in raw_markets:
        if raw is None:
            continue
        cleaned = str(raw).strip()
        if not cleaned:
            continue
        norm = cleaned.lower()
        grouped.setdefault(norm, [])
        if str(raw) not in grouped[norm]:
            grouped[norm].append(str(raw))

    variants_map: dict[str, list[str]] = {}
    for variants in grouped.values():
        canonical = _pick_canonical_label(variants, counts)
        variants_map[canonical] = sorted(variants)
    return sorted(variants_map.keys()), variants_map


def canonicalize_vn_market(value: Any, raw_to_canonical: dict[str, str] | None = None) -> str:
    """Chuẩn hóa một giá trị thị trường VN về nhãn duy nhất đúng chính tả."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    raw = str(value)
    if raw_to_canonical and raw in raw_to_canonical:
        return raw_to_canonical[raw]
    norm = raw.strip().lower()
    return VN_MARKET_CANONICAL_MAP.get(norm, raw.strip())


def prepare_usda_price_frame(df: pd.DataFrame, mode: str = "monthly") -> tuple[pd.DataFrame, list[Any]]:
    """Chuẩn hóa kỳ tham chiếu USDA FOB không phân biệt hoa/thường và sắp đúng thời gian.

    Args:
        df: DataFrame từ `v_usda_price_reference`.
        mode: `"monthly"` (chỉ 12 tháng), `"marketing"` (chỉ bình quân niên vụ MARKETING),
              hoặc `"all"` (cả tháng + MARKETING sắp xếp đúng thứ tự thời gian).

    Returns:
        `(frame_đã_chuẩn_hóa_và_sắp_xếp, danh_sách_nhãn_trục_X_theo_thời_gian)`.
    """
    if df.empty:
        return df.copy(), []

    out = df.copy()
    period_upper = out["reference_period"].astype(str).str.strip().str.upper()
    is_month = period_upper.isin(USDA_MONTH_ORDER)
    years = pd.to_numeric(out["reference_year"], errors="coerce").fillna(0).astype(int)

    if mode == "monthly":
        out = out[is_month].copy()
        if out.empty:
            return out, []
        pu = out["reference_period"].astype(str).str.strip().str.upper()
        yr = pd.to_numeric(out["reference_year"], errors="coerce").astype(int)
        out["period_num"] = pu.map(USDA_MONTH_ORDER).astype(int)
        out["sort_key"] = yr * 100 + out["period_num"]
        out["period_label"] = out["period_num"].astype(str).str.zfill(2) + "/" + yr.astype(str)
        out["time_axis"] = pd.to_datetime(
            yr.astype(str) + "-" + out["period_num"].astype(str).str.zfill(2) + "-01"
        )
        out = out.sort_values(["sort_key", "location_vi", "commodity_class_vi"]).reset_index(drop=True)
        return out, []

    if mode == "marketing":
        out = out[~is_month].copy()
        if out.empty:
            return out, []
        yr = pd.to_numeric(out["reference_year"], errors="coerce").astype(int)
        out["period_num"] = 13
        out["sort_key"] = yr * 100 + 13
        out["period_label"] = "Niên vụ " + yr.astype(str)
        out["time_axis"] = yr
        out = out.sort_values(["sort_key", "location_vi", "commodity_class_vi"]).reset_index(drop=True)
        return out, []

    # mode == "all": sắp xếp chặt chẽ theo sort_key (YYYYMM hoặc YYYY13 cho MARKETING).
    out["period_num"] = period_upper.map(USDA_MONTH_ORDER).fillna(13).astype(int)
    out["sort_key"] = years * 100 + out["period_num"]
    out["period_label"] = [
        f"{p:02d}/{y}" if p <= 12 else f"NV {y}"
        for y, p in zip(years.tolist(), out["period_num"].tolist())
    ]
    out["time_axis"] = out["period_label"]
    out = out.sort_values(["sort_key", "location_vi", "commodity_class_vi"]).reset_index(drop=True)
    ordered_labels = out.drop_duplicates(subset=["sort_key", "time_axis"])["time_axis"].tolist()
    return out, ordered_labels


def filter_valid_vn_quotes(
    df: pd.DataFrame,
    min_valid_price: float = VN_QUOTE_MIN_VALID_VND_KG,
) -> tuple[pd.DataFrame, int]:
    """Lọc bỏ bản ghi báo giá lúa gạo VN bất thường từ nguồn gốc (`price_vnd_kg < min_valid_price`)."""
    if df.empty or "price_vnd_kg" not in df.columns:
        return df.copy(), 0
    prices = pd.to_numeric(df["price_vnd_kg"], errors="coerce")
    invalid_mask = prices.notna() & (prices < float(min_valid_price))
    return df.loc[~invalid_mask].copy(), int(invalid_mask.sum())
