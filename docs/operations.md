# Hướng dẫn vận hành, Airflow DAG, CLI & Kiểm thử

## 1. Yêu cầu môi trường

- **Docker Desktop** (WSL2 backend, khuyến nghị phân bổ tối thiểu 8–10 GB RAM cho WSL2 khi chạy toàn bộ stack Lakehouse kèm `serving`).
- **Python host virtualenv**: `.venv-foundation` (dùng cho chạy kiểm thử unit, kiểm tra contract, đồng bộ `bi_serving` và pipeline dự báo cục bộ).
- **Biến môi trường**: Tùy chọn sao chép [`.env.example`](../.env.example) sang `.env` để đổi tài khoản hoặc cổng. Các script `.bat` và PowerShell tự động dùng `.env` nếu tồn tại, ngược lại dùng `.env.example`.

## 2. Quản lý vòng đời hệ thống

### 2.1. Qua file `.bat` (Windows)
- [`Khoi_Dong_He_Thong.bat`](../Khoi_Dong_He_Thong.bat): Gọi `scripts/local_demo/start.ps1` khởi động 8 service Lakehouse lõi (giữ nguyên dữ liệu).
- [`Mo_Dashboard_Streamlit.bat`](../Mo_Dashboard_Streamlit.bat): Bật dịch vụ `serving` (`--profile serving`), chờ `/_stcore/health` và mở `http://127.0.0.1:8501`.
- [`Chay_Du_Bao_Gia_Gao.bat`](../Chay_Du_Bao_Gia_Gao.bat): Chạy `jobs.forecasting.run_pipeline --from mart --with-multi-horizon` và đồng bộ 6 bảng dự báo nếu Trino đang bật.
- [`Dung_He_Thong.bat`](../Dung_He_Thong.bat): Gọi `scripts/local_demo/stop.ps1` kiểm tra idle và dừng êm toàn bộ container.

### 2.2. Qua PowerShell (`scripts/local_demo/`)

```powershell
# Kiểm tra compose.yaml và 21 file Raw + nso/metadata.txt (không bật container):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/start.ps1 -CheckOnly

# Khởi động hoặc mở lại stack hiện hữu (persistent volumes):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/start.ps1

# Kiểm tra trạng thái container, RAM và readiness smoke check:
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/status.ps1 -Smoke

# Dừng stack an toàn (không xóa volumes):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/stop.ps1

# Xem kế hoạch reset (chỉ dry-run):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/reset.ps1

# Xóa toàn bộ dữ liệu local của project tlcn-local (phải nhập chính xác: DELETE tlcn-local):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/reset.ps1 -DeleteData
```

## 3. Điều phối Airflow DAGs (`http://127.0.0.1:8085`)

Tất cả DAG đều cấu hình `schedule=None` (chỉ chạy thủ công khi người dùng kích hoạt):

| DAG ID | Tệp | Chức năng |
|---|---|---|
| `rice_lakehouse_end_to_end_pipeline` | [`dags/dag_end_to_end_pipeline.py`](../dags/dag_end_to_end_pipeline.py) | Chạy toàn trình: `run_bronze_ingestion` → `run_silver_pipeline` → `run_gold_pipeline` → `export_marts` → `run_forecasting` |
| `rice_lakehouse_ingestion` | [`dags/dag_ingestion_pipeline.py`](../dags/dag_ingestion_pipeline.py) | Nạp 9 nguồn Raw → Bronze và kiểm tra batch |
| `rice_lakehouse_silver_pipeline` | [`dags/dag_silver_pipeline.py`](../dags/dag_silver_pipeline.py) | Kiểm tra gate Bronze, chạy 9 Spark transform, DQ audit và phát tín hiệu `DQ_PASSED` |
| `rice_lakehouse_gold_pipeline` | [`dags/dag_gold_pipeline.py`](../dags/dag_gold_pipeline.py) | Preflight, dựng 8 dims + 9 facts, DQ01–DQ18, semantic SQL check và publish manifest |

Các khóa cấu hình `dag_run.conf` chính cho `rice_lakehouse_end_to_end_pipeline`:
- `export_forecast_mart` (mặc định `true`): Trích xuất `gold_prices_monthly.csv`, tạo `forecasting_mart.csv` và kiểm định DQ19.
- `sync_bi_serving` (mặc định `true`): Đồng bộ 11 bảng Gold `v_*` (tại `export_marts`) và 6 bảng dự báo `forecast_*` (tại `run_forecasting`) vào `iceberg.bi_serving`.
- `run_forecasting` (mặc định `true`): Chạy pipeline dự báo nếu môi trường có đủ thư viện ML (`matplotlib`, `sklearn`, `statsmodels`, `xgboost`).
- `with_multi_horizon` (mặc định `true`): Bao gồm dự báo đa bước 1–6T (Direct & Recursive) và dự báo 2026.

## 4. Lệnh CLI dành cho Developer

Sử dụng môi trường ảo cục bộ `.\.venv-foundation\Scripts\python.exe`:

```powershell
# Bật riêng Dashboard Streamlit:
docker compose --env-file .env.example --profile serving up -d serving

# Đồng bộ và kiểm tra đủ 17 bảng iceberg.bi_serving (11 Gold + 6 Forecast):
.\.venv-foundation\Scripts\python.exe -m jobs.analytics.sync_bi_serving --verify

# Chỉ kiểm tra số dòng hiện có trong iceberg.bi_serving:
.\.venv-foundation\Scripts\python.exe -m jobs.analytics.sync_bi_serving --verify-only

# Chỉ đồng bộ lại 6 bảng dự báo sau khi chạy model:
.\.venv-foundation\Scripts\python.exe -m jobs.analytics.sync_bi_serving --forecasts-only --verify

# Chạy lại pipeline dự báo 1-bước + đa bước 1–6T từ mart kèm DQ19:
.\.venv-foundation\Scripts\python.exe -m jobs.forecasting.run_pipeline --from mart --with-multi-horizon

# Truy vấn thử một Gold semantic query (có kiểm tra batch đã publish):
.\.venv-foundation\Scripts\python.exe -m jobs.gold.query_gold --view vw_nso_source_observations --year 2023

# Kiểm tra tĩnh contract Silver (9/9 READY) và mapping Gold:
.\.venv-foundation\Scripts\python.exe scripts/validate_silver_contracts.py
.\.venv-foundation\Scripts\python.exe scripts/validate_gold_contracts.py
```

## 5. Kiểm thử

### 5.1. Unit tests trên Windows host (`.venv-foundation`)
```powershell
.\.venv-foundation\Scripts\pytest.exe tests/unit/analytics tests/unit/forecasting tests/unit/gold/test_keys_rules_spec.py tests/unit/gold/test_publication.py tests/unit/serving tests/unit/silver/test_nso_v2_semantics.py tests/unit/test_job_entrypoints.py tests/unit/test_local_demo.py tests/unit/test_silver_contract_loader.py tests/unit/test_source_registry.py -q
```
> Lưu ý: Các bài kiểm thử yêu cầu thư viện chỉ cài trong container runtime (`psycopg2`, `pyarrow`, `pyiceberg`, `lxml`): `test_advisory_lock.py`, `test_chunk_idempotency.py`, `test_full_loader.py`, `test_quarantine_diagnostics.py`, `test_silver_quarantine.py`, `test_bronze_schema_preservation.py`, `test_adapters.py`, `test_semantic_delivery.py` và `test_end_to_end_dag.py` (một phần mock/import tầng ingestion).

### 5.2. Spark/Iceberg isolated tests (Docker)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/test_silver_isolated.ps1 -SkipDownload
```

### 5.3. Kiểm tra cấu hình Docker Compose
```powershell
docker compose --env-file .env.example config --quiet
docker compose --env-file .env.example --profile serving config --quiet
```

## 6. Nhật ký (Logs) & Xử lý sự cố thường gặp

- **Log Streamlit**: Mount tại `logs/serving/serving.log` (xoay vòng tự động, mỗi lỗi hiển thị `Mã lỗi: <error_id>` trên UI để tra cứu nhanh). Đặt `SERVING_SHOW_ERROR_DETAILS=1` khi cần debug traceback trực tiếp trên trình duyệt.
- **Trino chưa kết nối hoặc thiếu bảng**: Đảm bảo `Khoi_Dong_He_Thong.bat` đã chạy xong và Trino healthy tại `http://127.0.0.1:18080/v1/info`, sau đó chạy `sync_bi_serving --verify`.
- **Bảo vệ RAM Trino**: Trino giới hạn `query.max-memory=192MB` và JVM `-Xmx768M`. Khi chạy truy vấn ad-hoc lớn qua DBeaver/CLI, luôn lọc theo `year` / `month_key` hoặc dùng trực tiếp các bảng Parquet đã tính sẵn trong `iceberg.bi_serving`.
