"""Unit tests cho logging, error boundary, widget guard và bố cục Plotly chống đè chữ."""
from __future__ import annotations

import ast
import importlib
import logging
from pathlib import Path
import re
import sys
import types
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[3]
SERVING_APP = ROOT / "serving" / "app"
for p in (ROOT, SERVING_APP):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import logging_utils  # noqa: E402

_NO_HORIZONTAL_WIDGETS = frozenset({
    "selectbox",
    "multiselect",
    "slider",
    "number_input",
    "checkbox",
    "button",
    "download_button",
})


def test_no_widget_passes_invalid_horizontal_kwarg():
    py_files = sorted(SERVING_APP.rglob("*.py"))
    assert py_files
    offenders: list[str] = []
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if isinstance(func, ast.Attribute) and func.attr in _NO_HORIZONTAL_WIDGETS:
                for kw in node.keywords:
                    if kw.arg == "horizontal":
                        offenders.append(f"{py_file.relative_to(ROOT)}:{node.lineno} {func.attr}(horizontal=...)")
    assert not offenders, f"Widget không hỗ trợ horizontal: {offenders}"


def test_no_deprecated_use_container_width_in_serving_app():
    py_files = sorted(SERVING_APP.rglob("*.py"))
    assert py_files
    offenders: list[str] = []
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            for kw in node.keywords:
                if kw.arg == "use_container_width":
                    offenders.append(f"{py_file.relative_to(ROOT)}:{node.lineno}")
    assert not offenders, f"Còn dùng use_container_width (đã deprecated): {offenders}"


def test_logging_utils_never_imports_streamlit_or_ui():
    src = (SERVING_APP / "logging_utils.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "streamlit" and not alias.name.startswith("streamlit.")
                assert alias.name != "ui" and not alias.name.startswith("ui.")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert mod != "streamlit" and not mod.startswith("streamlit.")
            assert mod != "ui" and not mod.startswith("ui.")


def test_configure_logging_creates_file_is_idempotent_and_logs_traceback(tmp_path):
    log_dir = tmp_path / "serving_logs"
    logger = logging_utils.configure_logging("INFO", log_dir)
    handler_count = len(logger.handlers)
    assert handler_count == 2  # stdout + RotatingFileHandler

    # Gọi lại cùng cấu hình không nhân bản handler.
    logger_again = logging_utils.configure_logging("INFO", log_dir)
    assert logger_again is logger
    assert len(logger_again.handlers) == 2

    try:
        raise TypeError("Simulated bad widget kwarg")
    except TypeError as exc:
        error_id = logging_utils.log_exception(logger, "page.test", exc, widget="selectbox")

    assert re.fullmatch(r"ERR-\d{8}-[0-9A-F]{6}", error_id)
    for h in logger.handlers:
        h.flush()

    log_file = log_dir / logging_utils.LOG_FILE_NAME
    assert log_file.is_file()
    content = log_file.read_text(encoding="utf-8")
    assert error_id in content
    assert "context=page.test" in content
    assert "widget='selectbox'" in content
    assert "TypeError: Simulated bad widget kwarg" in content
    assert "Traceback (most recent call last):" in content

    # Đóng handler trên tmp_path trước khi pytest dọn dẹp trên Windows.
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    logger._tlcn_config_key = None  # type: ignore[attr-defined]


def test_configure_logging_falls_back_when_log_dir_unwritable(tmp_path):
    # Truyền đường dẫn file hiện có làm log_dir -> mkdir/RotatingFileHandler ném OSError.
    blocker = tmp_path / "not_a_dir"
    blocker.write_text("x", encoding="utf-8")

    logger = logging_utils.configure_logging("DEBUG", blocker)
    assert len(logger.handlers) == 1  # Chỉ còn stdout handler.
    assert logger.level == logging.DEBUG

    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    logger._tlcn_config_key = None  # type: ignore[attr-defined]


def _make_fake_streamlit(calls: list[tuple[str, Any]]) -> types.ModuleType:
    fake_st = types.ModuleType("streamlit")

    class _Expander:
        def __enter__(self):
            calls.append(("expander", "open"))
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    fake_st.error = lambda msg: calls.append(("error", msg))
    fake_st.warning = lambda msg: calls.append(("warning", msg))
    fake_st.code = lambda msg: calls.append(("code", msg))
    fake_st.expander = lambda label: _Expander()
    fake_st.plotly_chart = lambda fig, **kw: calls.append(("plotly_chart", kw))
    return fake_st


def test_error_boundary_catches_runtime_error_and_reraises_control_flow(monkeypatch, tmp_path):
    calls: list[tuple[str, Any]] = []
    monkeypatch.setitem(sys.modules, "streamlit", _make_fake_streamlit(calls))
    sys.modules.pop("ui.error_boundary", None)
    eb = importlib.import_module("ui.error_boundary")

    logger = logging_utils.configure_logging("INFO", tmp_path)

    # 1. Lỗi thông thường trong run_page_safely -> bắt gọn, gọi st.error có mã ERR-..., ghi file log.
    def _boom():
        raise RuntimeError("boom page")

    eb.run_page_safely(_boom, page_name="02_nso_vietnam", show_details=True)
    assert any(kind == "error" and "ERR-" in str(msg) for kind, msg in calls)
    assert any(kind == "code" and "RuntimeError: boom page" in str(msg) for kind, msg in calls)

    # 2. Lỗi trong safe_section -> cô lập bằng st.warning có mã ERR-...
    calls.clear()
    with eb.safe_section("chart:demo"):
        raise ValueError("bad chart data")
    assert any(kind == "warning" and "ERR-" in str(msg) for kind, msg in calls)

    # 3. StopException / RerunException PHẢI luôn được re-raise.
    class StopException(Exception):
        pass

    class RerunException(Exception):
        pass

    with pytest.raises(StopException):
        eb.run_page_safely(lambda: (_ for _ in ()).throw(StopException()), page_name="p")

    with pytest.raises(RerunException):
        with eb.safe_section("sec"):
            raise RerunException()

    assert eb.is_streamlit_control_exception(StopException()) is True
    assert eb.is_streamlit_control_exception(RerunException()) is True
    assert eb.is_streamlit_control_exception(RuntimeError("x")) is False

    for h in list(logger.handlers):
        h.flush()
        logger.removeHandler(h)
        h.close()
    logger._tlcn_config_key = None  # type: ignore[attr-defined]


def test_style_plotly_internal_title_wrapping_and_margins(monkeypatch):
    calls: list[tuple[str, Any]] = []
    monkeypatch.setitem(sys.modules, "streamlit", _make_fake_streamlit(calls))
    fake_plotly = types.ModuleType("plotly")
    fake_go = types.ModuleType("plotly.graph_objects")
    fake_go.Figure = object
    fake_plotly.graph_objects = fake_go
    monkeypatch.setitem(sys.modules, "plotly", fake_plotly)
    monkeypatch.setitem(sys.modules, "plotly.graph_objects", fake_go)
    sys.modules.pop("ui.error_boundary", None)
    sys.modules.pop("ui.components", None)
    comp = importlib.import_module("ui.components")

    class _FakeLayout:
        showlegend = None

    class _FakeFig:
        def __init__(self, n_traces: int):
            self.data = [object()] * n_traces
            self.layout = _FakeLayout()
            self.updated: dict[str, Any] = {}

        def update_layout(self, **kwargs):
            self.updated.update(kwargs)

    # Tiêu đề dài 1 cột đôi phải tự ngắt dòng bằng <br> và tăng margin.t theo số dòng.
    long_title = "So sánh dòng thương mại Niên vụ (MY) và Năm thương mại (TY) — không cộng gộp"
    wrapped, n_lines = comp._wrap_plotly_title(long_title, max_chars=46)
    assert n_lines >= 2 and "<br>" in wrapped

    fig_multi = _FakeFig(3)
    comp.style_plotly(fig_multi, long_title, "Triệu tấn", "Năm", title_max_chars=46)
    t_cfg = fig_multi.updated["title"]
    assert t_cfg["yref"] == "container"
    assert t_cfg["yanchor"] == "top"
    assert t_cfg["text"] == wrapped
    assert fig_multi.updated["showlegend"] is True
    assert fig_multi.updated["legend"]["yanchor"] == "top"
    assert fig_multi.updated["legend"]["y"] <= -0.28
    assert fig_multi.updated["margin"]["t"] >= 62 + 22 * (n_lines - 1)
    assert fig_multi.updated["margin"]["b"] >= 96
    assert fig_multi.updated["yaxis"]["title"]["text"] == "Triệu tấn"
    assert fig_multi.updated["xaxis"]["title"]["text"] == "Năm"

    # Legend top -> tăng top margin đủ chỗ cho cả title + legend ngang.
    fig_top = _FakeFig(2)
    comp.style_plotly(fig_top, "Ngắn gọn", "MAE", "Mô hình", legend_position="top")
    assert fig_top.updated["legend"]["yanchor"] == "bottom"
    assert fig_top.updated["margin"]["t"] >= 92

    # Đơn chuỗi -> tự ẩn legend, giảm bottom margin.
    fig_single = _FakeFig(1)
    comp.style_plotly(fig_single, "Biểu đồ đơn", "kg/ha", "Năm")
    assert fig_single.updated["showlegend"] is False
    assert fig_single.updated["margin"]["b"] == 48
