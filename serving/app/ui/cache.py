"""Wrapper cache (`@st.cache_resource` & `@st.cache_data`) và xử lý lỗi thân thiện cho UI."""
from __future__ import annotations

import logging
from typing import Any, Callable

import streamlit as st

from config import ServingConfig, load_config
from logging_utils import ROOT_LOGGER_NAME, log_exception
from services import (
    ServingDataError,
    TableNotReadyError,
    TrinoConnectionError,
    check_health,
    create_connection,
    load_dq19_reports,
    queries,
)

logger = logging.getLogger(f"{ROOT_LOGGER_NAME}.cache")

CACHE_TTL_SECONDS = 300
AUDIT_CACHE_TTL_SECONDS = 120


@st.cache_resource
def get_config() -> ServingConfig:
    return load_config()


@st.cache_resource
def get_connection() -> Any:
    return create_connection(get_config())


def _safe_call(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any | None:
    fn_name = getattr(fn, "__name__", "unknown")
    try:
        return fn(*args, **kwargs)
    except TrinoConnectionError as exc:
        cfg = get_config()
        error_id = log_exception(logger, f"query.{fn_name}", exc)
        st.error(
            f"Không thể kết nối tới Trino tại `{cfg.trino_url}`. "
            "Hãy chạy `Khoi_Dong_He_Thong.bat` (hoặc đảm bảo container `trino` đang healthy) rồi bấm **Làm mới dữ liệu**. "
            f"(Mã lỗi: `{error_id}`)"
        )
        return None
    except TableNotReadyError as exc:
        error_id = log_exception(logger, f"query.{fn_name}", exc)
        st.warning(
            f"Dữ liệu trong `iceberg.bi_serving` chưa sẵn sàng ({exc}). "
            "Hãy đồng bộ bằng lệnh: `python -m jobs.analytics.sync_bi_serving --verify` "
            f"(Mã lỗi: `{error_id}`)"
        )
        return None
    except ServingDataError as exc:
        error_id = log_exception(logger, f"query.{fn_name}", exc)
        st.error(f"Không thể tải dữ liệu từ Trino: {exc} (Mã lỗi: `{error_id}`)")
        return None
    except ValueError as exc:
        error_id = log_exception(logger, f"query.{fn_name}", exc)
        st.warning(f"Tham số lọc không hợp lệ: {exc} (Mã lỗi: `{error_id}`)")
        return None
    except Exception as exc:
        error_id = log_exception(logger, f"query.{fn_name}", exc)
        st.error(
            f"Đã xảy ra lỗi không mong muốn khi truy vấn dữ liệu (Mã lỗi: `{error_id}`). "
            "Vui lòng thử làm mới trang hoặc kiểm tra `logs/serving/serving.log`."
        )
        return None


def run_safe_query(loader_fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any | None:
    """Chạy hàm tải dữ liệu đã cache, hiển thị thông báo thân thiện thay vì stack trace."""
    return _safe_call(loader_fn, *args, **kwargs)


@st.cache_data(ttl=60, show_spinner=False)
def cached_health() -> dict[str, Any]:
    return check_health(get_connection(), get_config())


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_inventory():
    return queries.get_serving_inventory(get_connection(), get_config())


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_nso_annual(year_min: int | None = None, year_max: int | None = None):
    return queries.get_nso_national_annual(get_connection(), get_config(), year_min, year_max)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_nso_seasonal(year_min: int | None = None, year_max: int | None = None):
    return queries.get_nso_national_seasonal(get_connection(), get_config(), year_min, year_max)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_nso_yield(year_min: int | None = None, year_max: int | None = None):
    return queries.get_nso_reported_yield(get_connection(), get_config(), year_min, year_max)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_nso_provincial(
    year_min: int | None = None,
    year_max: int | None = None,
    geo_level: str | None = None,
    season: str | None = None,
):
    return queries.get_nso_provincial(get_connection(), get_config(), year_min, year_max, geo_level, season)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_fao_production(
    year_min: int | None = None,
    year_max: int | None = None,
    core_only: bool = False,
    country_only: bool = True,
):
    return queries.get_fao_production(get_connection(), get_config(), year_min, year_max, core_only, country_only)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_sua_components(year_min: int | None = None, year_max: int | None = None):
    return queries.get_sua_components(get_connection(), get_config(), year_min, year_max)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_usda_psd(my_min: int | None = None, my_max: int | None = None):
    return queries.get_usda_psd(get_connection(), get_config(), my_min, my_max)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_wb_benchmark(
    year_min: int | None = None,
    year_max: int | None = None,
    series_group: str | None = None,
):
    return queries.get_wb_benchmark(get_connection(), get_config(), year_min, year_max, series_group)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_usda_price_reference(year_min: int | None = None, year_max: int | None = None):
    return queries.get_usda_price_reference(get_connection(), get_config(), year_min, year_max)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_vn_quote_options() -> dict[str, Any]:
    return queries.get_vn_quote_options(get_connection(), get_config())


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_vn_quote(
    year_min: int | None = None,
    year_max: int | None = None,
    markets: tuple[str, ...] = (),
    commodities: tuple[str, ...] = (),
    price_types: tuple[str, ...] = (),
):
    return queries.get_vn_quote(
        get_connection(),
        get_config(),
        year_min=year_min,
        year_max=year_max,
        markets=markets,
        commodities=commodities,
        price_types=price_types,
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_trade_bilateral(
    year_min: int | None = None,
    year_max: int | None = None,
    direction: str | None = None,
    core_only: bool = False,
):
    return queries.get_trade_vn_bilateral(get_connection(), get_config(), year_min, year_max, direction, core_only)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_forecast_predictions_1step(models: tuple[str, ...] = ()):
    return queries.get_forecast_predictions_1step(get_connection(), get_config(), models=models or None)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_forecast_metrics_1step(eval_period: str | None = None):
    return queries.get_forecast_metrics_1step(get_connection(), get_config(), eval_period=eval_period)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_forecast_mh_predictions(
    strategy: str | None = None,
    horizon: int | None = None,
    models: tuple[str, ...] = (),
):
    return queries.get_forecast_multi_horizon_predictions(
        get_connection(), get_config(), strategy=strategy, horizon=horizon, models=models or None
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_forecast_mh_metrics(strategy: str | None = None, eval_period: str | None = None):
    return queries.get_forecast_multi_horizon_metrics(
        get_connection(), get_config(), strategy=strategy, eval_period=eval_period
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_forecast_future_2026(strategy: str | None = None):
    return queries.get_forecast_future_2026(get_connection(), get_config(), strategy=strategy)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def cached_forecast_direct_vs_recursive(eval_period: str | None = None):
    return queries.get_forecast_direct_vs_recursive(get_connection(), get_config(), eval_period=eval_period)


@st.cache_data(ttl=AUDIT_CACHE_TTL_SECONDS, show_spinner=False)
def cached_dq19_reports() -> dict[str, Any]:
    return load_dq19_reports(get_config().forecast_audit_dir)
