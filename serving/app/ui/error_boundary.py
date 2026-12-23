"""Error boundary cho trang và từng cụm biểu đồ Streamlit kèm mã lỗi đối chiếu log."""
from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
import logging
from typing import Any

import streamlit as st

from logging_utils import ROOT_LOGGER_NAME, log_exception

logger = logging.getLogger(f"{ROOT_LOGGER_NAME}.error_boundary")

_CONTROL_EXCEPTION_NAMES = frozenset({"StopException", "RerunException", "ScriptControlException"})


def is_streamlit_control_exception(exc: BaseException) -> bool:
    """Nhận diện exception điều khiển luồng nội bộ của Streamlit để luôn re-raise."""
    return any(cls.__name__ in _CONTROL_EXCEPTION_NAMES for cls in type(exc).__mro__)


def render_error_banner(
    message: str,
    error_id: str,
    exc: BaseException | None = None,
    *,
    show_details: bool = False,
    severity: str = "error",
) -> None:
    """Hiển thị thông báo lỗi thân thiện kèm mã `ERR-...` và hướng dẫn xem log."""
    full_msg = (
        f"{message}\n\n"
        f"Mã lỗi: `{error_id}` · Chi tiết đã được ghi vào `logs/serving/serving.log` "
        "(hoặc `docker compose logs serving`)."
    )
    if severity == "warning":
        st.warning(full_msg)
    else:
        st.error(full_msg)

    if show_details and exc is not None:
        with st.expander("Chi tiết kỹ thuật"):
            st.code(f"{type(exc).__name__}: {exc}")


def run_page_safely(
    nav_fn: Callable[[], Any],
    page_name: str = "unknown",
    *,
    show_details: bool = False,
) -> None:
    """Bọc `nav.run()` để cô lập lỗi runtime của trang và ghi đầy đủ traceback ra log."""
    try:
        nav_fn()
    except BaseException as exc:
        if is_streamlit_control_exception(exc) or isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        error_id = log_exception(logger, f"page.{page_name}", exc)
        render_error_banner(
            "Trang gặp sự cố khi hiển thị. Bạn có thể chọn trang khác ở thanh bên hoặc bấm **Làm mới dữ liệu**.",
            error_id,
            exc,
            show_details=show_details,
            severity="error",
        )


@contextmanager
def safe_section(section_name: str, *, show_details: bool = False) -> Iterator[None]:
    """Cô lập lỗi cho từng biểu đồ/khối nội dung mà không làm sập toàn bộ trang."""
    try:
        yield
    except Exception as exc:
        if is_streamlit_control_exception(exc):
            raise
        error_id = log_exception(logger, f"section.{section_name}", exc)
        render_error_banner(
            f"Không thể hiển thị mục `{section_name}` do lỗi xử lý dữ liệu hoặc biểu đồ.",
            error_id,
            exc,
            show_details=show_details,
            severity="warning",
        )
