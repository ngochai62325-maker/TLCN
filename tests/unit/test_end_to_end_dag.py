"""Kiểm thử cấu trúc và luồng chạy của các DAG trên Windows host (không cần cài Airflow)."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
import types
from unittest.mock import MagicMock

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = ROOT / "dags"


class _FakeTask:
    def __init__(self, task_id: str, **kwargs):
        self.task_id = task_id
        for k, v in kwargs.items():
            setattr(self, k, v)
        self.upstream_task_ids: set[str] = set()
        self.downstream_task_ids: set[str] = set()

    def __rshift__(self, other):
        if isinstance(other, list):
            for item in other:
                self >> item
            return other
        self.downstream_task_ids.add(other.task_id)
        other.upstream_task_ids.add(self.task_id)
        return other

    def __rrshift__(self, other):
        if isinstance(other, list):
            for item in other:
                item >> self
        return self


class _FakeDAG:
    _current = None

    def __init__(self, dag_id: str, **kwargs):
        self.dag_id = dag_id
        for k, v in kwargs.items():
            setattr(self, k, v)
        self.tasks: dict[str, _FakeTask] = {}

    def __enter__(self):
        _FakeDAG._current = self
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        _FakeDAG._current = None

    def get_task(self, task_id: str) -> _FakeTask:
        return self.tasks[task_id]

    @property
    def task_ids(self) -> list[str]:
        return list(self.tasks.keys())


def _register(t: _FakeTask) -> _FakeTask:
    if _FakeDAG._current is not None:
        _FakeDAG._current.tasks[t.task_id] = t
    return t


class _FakeDecoratorTask(_FakeTask):
    def __init__(self, fn, task_id=None, **kwargs):
        self.fn = fn
        self.python_callable = fn
        self.kwargs = kwargs
        super().__init__(task_id or fn.__name__, **kwargs)

    def override(self, task_id: str | None = None, **kwargs):
        return _FakeDecoratorTask(self.fn, task_id=task_id or self.task_id, **{**self.kwargs, **kwargs})

    def __call__(self, *args, **kwargs):
        return _register(_FakeTask(self.task_id, python_callable=self.fn, op_args=args, **self.kwargs))


def _load_dag(filename: str, monkeypatch):
    airflow_mod = types.ModuleType("airflow")
    airflow_mod.DAG = _FakeDAG
    decorators_mod = types.ModuleType("airflow.decorators")
    decorators_mod.task = lambda task_id=None, **kw: (lambda fn: _FakeDecoratorTask(fn, task_id=task_id, **kw))
    operators_mod = types.ModuleType("airflow.operators")
    empty_mod = types.ModuleType("airflow.operators.empty")

    class EmptyOperator(_FakeTask):
        def __init__(self, task_id: str, **kwargs):
            super().__init__(task_id, **kwargs)
            _register(self)

    empty_mod.EmptyOperator = EmptyOperator
    trigger_mod = types.ModuleType("airflow.operators.trigger_dagrun")

    class TriggerDagRunOperator(_FakeTask):
        def __init__(self, task_id: str, **kwargs):
            super().__init__(task_id, **kwargs)
            _register(self)

    trigger_mod.TriggerDagRunOperator = TriggerDagRunOperator
    pendulum_mod = types.ModuleType("pendulum")
    pendulum_mod.datetime = lambda *a, **k: f"{a[0]}-{a[1]:02d}-{a[2]:02d}"

    for name, mod in {
        "airflow": airflow_mod,
        "airflow.decorators": decorators_mod,
        "airflow.operators": operators_mod,
        "airflow.operators.empty": empty_mod,
        "airflow.operators.trigger_dagrun": trigger_mod,
        "pendulum": pendulum_mod,
    }.items():
        monkeypatch.setitem(sys.modules, name, mod)

    path = DAGS_DIR / filename
    spec = importlib.util.spec_from_file_location(f"test_dag_mod_{path.stem}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_bronze_and_silver_dags_nine_sources(monkeypatch):
    bronze = _load_dag("dag_ingestion_pipeline.py", monkeypatch).dag
    assert bronze.dag_id == "rice_lakehouse_ingestion"
    assert len([t for t in bronze.task_ids if t.startswith("ingest_")]) == 9
    assert "end_lakehouse_ingestion" in bronze.get_task("verify_bronze_batch").downstream_task_ids

    silver_mod = _load_dag("dag_silver_pipeline.py", monkeypatch)
    silver = silver_mod.dag
    assert silver.dag_id == "rice_lakehouse_silver_pipeline"
    assert len([t for t in silver.task_ids if t.startswith("transform_")]) == 9

    from ingestion.orchestration import pipeline_tasks as tasks

    fake_batch = {
        "status": "PASSED",
        "profile": "local_nine",
        "bronze_inputs": {s: {"snapshot_id": "999", "proved_run_id": f"run-{s}"} for s in silver_mod.DATASETS},
    }
    calls = []
    monkeypatch.setattr(silver_mod, "resolve_local_bronze_batch", lambda conf=None: fake_batch)
    monkeypatch.setattr(silver_mod, "trigger_spark_job", lambda **kw: calls.append(kw) or {"status": "PASSED"})
    gate_res = silver.get_task("gate_check_bronze").python_callable(dag_run=MagicMock(conf={}), run_id="r1")
    assert gate_res["bronze_inputs"] == fake_batch["bronze_inputs"]


def test_end_to_end_dag_chain_and_export_marts(monkeypatch, tmp_path):
    mod = _load_dag("dag_end_to_end_pipeline.py", monkeypatch)
    dag = mod.dag
    expected = ["run_bronze_ingestion", "run_silver_pipeline", "run_gold_pipeline", "export_marts", "run_forecasting"]
    assert list(dag.task_ids) == expected
    for prev, nxt in zip(expected, expected[1:]):
        assert nxt in dag.get_task(prev).downstream_task_ids

    import analytics.powerbi as powerbi_mod
    from jobs.forecasting import build_forecasting_mart, extract_gold_prices

    fc_dir = tmp_path / "exports" / "forecast"
    fc_dir.mkdir(parents=True)
    raw_df = pd.DataFrame({"month_key": [202401], "wb_vn5_usd_t": [500.0]})
    mart_df = pd.DataFrame({"month_key": [202401], "split": ["test"], "y": [500.0]})

    monkeypatch.setattr(powerbi_mod, "export_bundle", lambda root, **kw: (Path(root) / "b1", {"published_batch": "b" * 64, "outputs": {"fact_overview.csv": {"rows": 9}}}))
    monkeypatch.setattr(powerbi_mod, "verify_bundle", lambda folder, **kw: {"status": "COMPLETE"})
    monkeypatch.setattr(extract_gold_prices, "extract_all", lambda out_dir=None, **kw: raw_df.to_csv(Path(out_dir) / "gold_prices_monthly.csv", index=False) or {"rows": 204})

    import forecasting.mart as mart_mod
    monkeypatch.setattr(mart_mod, "build_mart", lambda raw: mart_df)
    monkeypatch.setattr(mart_mod, "check_dq19", lambda raw, mart: {"dq19_status": "PASS"})

    import analytics.bi_serving as bi_serving_mod
    monkeypatch.setattr(bi_serving_mod, "sync_views", lambda trino_url=None: ["v_nso_provincial"])

    res_default = mod.run_export_marts(conf={}, root=tmp_path)
    assert res_default["status"] == "SUCCESS"
    assert res_default["powerbi"] is None
    assert res_default["forecast_mart"]["dq19"]["dq19_status"] == "PASS"
    assert res_default["bi_serving_views"] == ["v_nso_provincial"]

    res = mod.run_export_marts(conf={"export_powerbi": True, "verify_powerbi": False}, root=tmp_path)
    assert res["status"] == "SUCCESS"
    assert res["powerbi"]["rows"] == {"fact_overview.csv": 9}
    assert res["forecast_mart"]["dq19"]["dq19_status"] == "PASS"
    assert res["bi_serving_views"] == ["v_nso_provincial"]


def test_run_forecasting_models_success_and_missing_ml_libs(monkeypatch, tmp_path):
    mod = _load_dag("dag_end_to_end_pipeline.py", monkeypatch)
    fc_dir = tmp_path / "exports" / "forecast"
    fc_dir.mkdir(parents=True)
    (fc_dir / "forecasting_mart.csv").write_text("month_key,y\n202301,440.0\n", encoding="utf-8")

    import jobs.forecasting.run_pipeline as rp_mod

    monkeypatch.setattr(
        rp_mod,
        "run_pipeline",
        lambda **kw: (
            pd.DataFrame({"month_key": [202301], "model_name": ["naive"]}),
            pd.DataFrame({"model_name": ["naive"], "mape": [3.0]}),
        ),
    )
    import analytics.bi_serving as bi_serving_mod
    monkeypatch.setattr(bi_serving_mod, "sync_forecast_tables", lambda forecast_dir=None, trino_url=None: {"forecast_future_2026": 60})

    ok_res = mod.run_forecasting_models(conf={}, root=tmp_path)
    assert ok_res["status"] == "SUCCESS"
    assert ok_res["predictions_rows"] == 1
    assert ok_res["metrics_rows"] == 1
    assert ok_res["bi_serving_tables"] == {"forecast_future_2026": 60}

    import builtins

    real_import = builtins.__import__

    def _missing_xgb(name, *args, **kwargs):
        if name == "xgboost":
            raise ImportError("No module named 'xgboost'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _missing_xgb)
    skip_res = mod.run_forecasting_models(conf={}, root=tmp_path)
    assert skip_res["status"] == "SKIPPED_MISSING_ML_LIBS"
    assert "xgboost" in skip_res["detail"]


def test_gold_and_e2e_dags_import_on_windows_host_without_airflow():
    for filename in ("dag_gold_pipeline.py", "dag_end_to_end_pipeline.py"):
        path = DAGS_DIR / filename
        spec = importlib.util.spec_from_file_location(f"host_import_{path.stem}", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        assert mod.dag is not None
