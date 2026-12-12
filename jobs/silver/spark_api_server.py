#!/usr/bin/env python3
"""HTTP server cổng 5005 chạy các job Spark Silver & Gold tuần tự từ Airflow."""

import glob
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
from threading import Lock, Timer
import traceback

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR / "src"))
for _p in [*glob.glob("/opt/spark/python/lib/py4j-*.zip"), "/opt/spark/python", str(ROOT_DIR)]:
    if _p not in sys.path and os.path.exists(_p):
        sys.path.insert(0, _p)

from gold.pipeline import code_fingerprint
from gold.views import SEMANTIC_VERSION
from silver.framework import DATASETS, SilverTransformationFramework, active_profile, audit_tables, check_bronze

GOLD_CODE_FINGERPRINT = code_fingerprint()
JOBS_DIR = Path(__file__).resolve().parent
logger = logging.getLogger("spark_api_server")
JOB_LOCK = Lock()
_WARM_SPARK = None
_IDLE_TIMER = None


def _stop_warm_spark():
    global _WARM_SPARK, _IDLE_TIMER
    if _IDLE_TIMER is not None:
        _IDLE_TIMER.cancel()
        _IDLE_TIMER = None
    if _WARM_SPARK is not None:
        try:
            _WARM_SPARK.stop()
        except Exception:
            pass
        _WARM_SPARK = None
    try:
        from pyspark import SparkContext
        gw = getattr(SparkContext, "_gateway", None)
        if gw is not None:
            proc = getattr(gw, "proc", None)
            try:
                gw.shutdown()
            except Exception:
                pass
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except Exception:
                    proc.kill()
                    proc.wait(timeout=5)
            SparkContext._gateway = None
            SparkContext._jvm = None
    except Exception:
        pass


def _schedule_idle_stop(seconds=60.0):
    global _IDLE_TIMER
    if _IDLE_TIMER is not None:
        _IDLE_TIMER.cancel()

    def _cleanup():
        with JOB_LOCK:
            _stop_warm_spark()

    _IDLE_TIMER = Timer(seconds, _cleanup)
    _IDLE_TIMER.daemon = True
    _IDLE_TIMER.start()


def _get_warm_spark(ansi=False):
    global _WARM_SPARK
    if _IDLE_TIMER is not None:
        _IDLE_TIMER.cancel()
    for p in [*glob.glob("/opt/spark/python/lib/py4j-*.zip"), "/opt/spark/python", str(ROOT_DIR)]:
        if p not in sys.path and os.path.exists(p):
            sys.path.insert(0, p)
    os.environ.setdefault("SPARK_HOME", "/opt/spark")
    driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "1536m")
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--master local[2] --driver-memory {driver_mem} --conf spark.ui.enabled=false "
        "--conf spark.sql.execution.arrow.pyspark.enabled=true "
        "--conf spark.sql.shuffle.partitions=4 --conf spark.sql.defaultCatalog=spark_catalog pyspark-shell"
    )
    if _WARM_SPARK is None:
        from silver.engine import get_spark_session
        _WARM_SPARK = get_spark_session("RiceLakehouseRunner")
    _WARM_SPARK.catalog.clearCache()
    _WARM_SPARK.conf.set("spark.sql.ansi.enabled", "true" if ansi else "false")
    return _WARM_SPARK


def _use_in_process():
    return Path("/opt/spark/python").exists() and os.environ.get("SPARK_API_IN_PROCESS", "1") == "1"


class SparkApiHandler(BaseHTTPRequestHandler):
    def _send_json(self, status_code, data):
        encoded = json.dumps(data).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self):
        if self.path != "/health":
            self._send_json(404, {"error": "Not found"})
            return
        health = {
            "status": "ok",
            "local_profile": active_profile(),
            "gold_model": "gold-20261025.1",
            "gold_semantic_version": SEMANTIC_VERSION,
            "gold_code_fingerprint": GOLD_CODE_FINGERPRINT,
        }
        self._send_json(200, health)

    def do_POST(self):
        if self.path != "/run":
            self._send_json(404, {"error": "Not found"})
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            request = json.loads(self.rfile.read(length))
            if request.get("job") == "run_gold.py":
                self._run_gold(request)
                return

            dataset = request.get("dataset", "all")
            mode = request.get("mode", "full")
            action = request.get("action", "run")
            profile = request.get("profile") or active_profile()
            if dataset not in DATASETS and dataset != "all":
                raise ValueError(f"Unknown dataset: {dataset}")

            with JOB_LOCK:
                if _use_in_process():
                    try:
                        spark = _get_warm_spark(ansi=False)
                        from jobs.silver.run_all_silver import datasets as load_datasets, run_pipeline, selected_sources
                        contract_dir = str(ROOT_DIR / "contracts/silver")
                        if action in ("check-bronze", "audit"):
                            framework = SilverTransformationFramework(spark, contract_dir, profile=profile)
                            selected = [framework.contract(k) for k in selected_sources(dataset, load_datasets(contract_dir))]
                            raw_res = check_bronze(spark, selected) if action == "check-bronze" else audit_tables(spark, selected)
                        else:
                            snap = int(request["bronze_snapshot_id"]) if request.get("bronze_snapshot_id") is not None else None
                            raw_res = run_pipeline(
                                dataset=dataset, mode=mode, run_id=request.get("run_id"),
                                pipeline_run_id=request.get("pipeline_run_id"), contract_dir=contract_dir,
                                spark=spark, profile=profile, bronze_snapshot_id=snap,
                            )
                        _schedule_idle_stop()
                        self._send_json(200, {"status": "SUCCESS", "exit_code": 0, "result": json.loads(json.dumps(raw_res, default=str)), "output": ""})
                        return
                    except Exception:
                        _stop_warm_spark()
                        self._send_json(500, {"status": "FAILED", "exit_code": 1, "result": None, "output": traceback.format_exc()[-4000:]})
                        return

                cmd = ["/opt/spark/bin/spark-submit", str(JOBS_DIR / "run_all_silver.py"), "--mode", mode, "--dataset", dataset]
                if action != "run":
                    cmd.append(f"--{action}")
                proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=3300)
                result = next((json.loads(l.split("=", 1)[1]) for l in proc.stdout.splitlines() if l.startswith("SILVER_RESULT=")), None)
                ok = proc.returncode == 0 and result is not None
                self._send_json(200 if ok else 500, {"status": "SUCCESS" if ok else "FAILED", "exit_code": proc.returncode, "result": result, "output": proc.stdout[-4000:]})
        except Exception as exc:
            logger.exception("Spark API error")
            self._send_json(500, {"error": str(exc)})

    def _run_gold(self, request):
        from gold.api import command
        args = command(request, ROOT_DIR)
        with JOB_LOCK:
            if _use_in_process():
                try:
                    from gold.pipeline import execute, runtime_resources, success_context
                    from gold.views import require_semantic_definitions
                    runtime_resources(min_available_mib=1024 if _WARM_SPARK is None else 256)
                    success_context(request.get("silver_run_id"))
                    require_semantic_definitions()
                    spark = _get_warm_spark(ansi=True)
                    result = execute(spark, request["action"], request["owner_run_id"], request.get("silver_run_id"), request.get("source"))
                    if request["action"] == "publish":
                        _stop_warm_spark()
                    else:
                        _schedule_idle_stop()
                    self._send_json(200, {"status": "SUCCESS", "exit_code": 0, "result": result, "output": ""})
                    return
                except Exception:
                    _stop_warm_spark()
                    self._send_json(500, {"status": "FAILED", "exit_code": 1, "result": None, "output": traceback.format_exc()[-6000:]})
                    return
            proc = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=3300)
        result = next((json.loads(l.split("=", 1)[1]) for l in proc.stdout.splitlines() if l.startswith("GOLD_RESULT=")), None)
        ok = proc.returncode == 0 and result is not None
        self._send_json(200 if ok else 500, {"status": "SUCCESS" if ok else "FAILED", "exit_code": proc.returncode, "result": result, "output": proc.stdout[-6000:]})


def main():
    logging.basicConfig(level=logging.INFO)
    server = ThreadingHTTPServer(("0.0.0.0", 5005), SparkApiHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        _stop_warm_spark()


if __name__ == "__main__":
    main()
