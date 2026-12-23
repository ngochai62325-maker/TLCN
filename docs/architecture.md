# Kiến trúc hệ thống TLCN Rice Lakehouse (`tlcn-local`)

Hệ thống triển khai kiến trúc **Medallion Lakehouse** cục bộ trên một file Docker Compose duy nhất ([`compose.yaml`](../compose.yaml)), tích hợp 9 nguồn dữ liệu lúa gạo thực tế theo profile `local_nine` và phục vụ trực tiếp phân tích/dự báo trên Trino + Streamlit.

## 1. Năm tầng dữ liệu & xử lý

```text
[1] Raw Local (data/raw/) — pin SHA-256 trong config/local_raw_manifest.json
        │  9 nguồn, 21 file (+ data/raw/nso/metadata.txt)
        ▼
[2] Bronze (iceberg.bronze.*) — src/ingestion/
        │  Airflow DAG: rice_lakehouse_ingestion
        │  FullLoader + BronzeIcebergWriter + PostgreSQL metadata & advisory lock
        ▼
[3] Silver (iceberg.silver_local.*) — src/silver/ + contracts/silver/*.yaml
        │  Airflow DAG: rice_lakehouse_silver_pipeline -> Spark API (runner:5005)
        │  5 bước: Đọc Bronze pin -> Transform -> DQ -> Quarantine (dead_letters) -> MERGE
        │  Chuẩn tham chiếu: 1.414.527 quan sát + 17 bản ghi dead_letters
        ▼
[4] Gold (iceberg.gold_local.*) — src/gold/ + docs/gold/dim_fact_v3.dbml
        │  Airflow DAG: rice_lakehouse_gold_pipeline
        │  8 dimensions + 9 facts + 4 semantic SQL (queries/gold/) + DQ01–DQ18
        │  Publication manifest bất biến trên MinIO (bucket: warehouse)
        ▼
[5] Serving & Analytics — src/analytics/, src/forecasting/, serving/
        ├─> exports/forecast/: Dự báo 1-bước, đa bước 1–6T, 2026 & 3 báo cáo DQ19 (JSON)
        ├─> iceberg.bi_serving: 11 bảng v_* (từ Gold) + 6 bảng forecast_* (từ exports/forecast/)
        ├─> serving/ (Streamlit 8 trang, cổng 8501): Đọc iceberg.bi_serving qua Trino
        └─> notebooks/analytics/ (6 notebooks EDA): Đọc Gold đã publish qua EDAClient
```

## 2. Chi tiết từng tầng

### 2.1. Raw & Bronze (`src/ingestion/`)
- Danh sách 9 nguồn được khai báo tập trung tại [`config/ingestion/source_registry.yaml`](../config/ingestion/source_registry.yaml) và đối chiếu checksum bằng [`config/local_raw_manifest.json`](../config/local_raw_manifest.json).
- `IngestionEngine` thực hiện kiểm tra readiness, khóa nguồn bằng PostgreSQL advisory lock, chọn `FullLoader`, ghi dữ liệu vào Iceberg qua `BronzeIcebergWriter` kèm 8 cột audit lineage (`_ingestion_run_id`, `_ingestion_batch_id`, `_ingestion_chunk_id`, `_ingestion_timestamp`, `_source_id`, `_source_file`, `_source_checksum`, `_source_snapshot_id`).
- Các lỗi đầu vào hoặc sai lệch schema được ghi chẩn đoán qua `quarantine_manager.py` và lưu metadata trong PostgreSQL.

### 2.2. Silver (`src/silver/`, `contracts/silver/`)
- Chín file YAML contract tại [`contracts/silver/`](../contracts/silver/) quy định schema đích, kiểu dữ liệu, khóa nghiệp vụ và quy tắc chất lượng dữ liệu.
- `src/silver/framework.py` điều phối tuần tự 9 dataset (`faostat_production`, `faostat_monthly_price`, `faostat_supply_utilization`, `faostat_trade`, `usda_psd`, `usda_rice_yearbook`, `worldbank_pinksheet`, `thitruongnongsan`, `nso`) qua Spark API server (`jobs/silver/spark_api_server.py`).
- Các bản ghi vi phạm quy tắc `QUARANTINE` được định tuyến vào `iceberg.silver_local.dead_letters` (tổng 17 bản ghi: 4 xung đột giá từ `thitruongnongsan` và 13 dòng loại trừ cấu trúc từ `nso_exclusions`).
- Chi tiết quy tắc làm sạch và số dòng tham chiếu: [Data Catalog](silver/data_catalog.md), [Cleaning Rules](silver/cleaning_rules.md), [Schemas](silver/schemas.md).

### 2.3. Gold (`src/gold/`, `queries/gold/`)
- Mô hình Star Schema phiên bản `gold-20261025.1` gồm **8 dimensions vật lý và 9 facts vật lý** trong `iceberg.gold_local`, cộng với **4 semantic SQL queries** kiểm soát phiên bản tại [`queries/gold/`](../queries/gold/).
- Toàn bộ khóa dimension và fact dùng hàm băm tất định SHA-256 (`src/gold/keys.py`) để đảm bảo khớp giữa Python và Spark Catalyst.
- Chỉ publish manifest vào MinIO sau khi vượt qua kiểm tra DQ01–DQ18 và đối soát 9 nguồn; replay với cùng đầu vào trả về trạng thái `NOOP`.
- Chi tiết thiết kế và quy tắc phân tích an toàn: [Gold README](gold/README.md).

### 2.4. Forecasting & Serving (`src/forecasting/`, `src/analytics/`, `serving/`)
- Pipeline dự báo (`jobs/forecasting/run_pipeline.py`) trích xuất chuỗi giá từ Gold, tạo `forecasting_mart.csv`, huấn luyện 5 mô hình (`naive`, `sarima`, `xgb_base`, `xgb_competitor`, `sarimax_exog`) cho cả 1-bước và đa bước 1–6 tháng (Direct & Recursive), dự báo 01–06/2026 và thực thi kiểm định chống rò rỉ **DQ19**.
- [`src/analytics/bi_serving.py`](../src/analytics/bi_serving.py) đồng bộ **17 bảng Parquet/Iceberg** vào `iceberg.bi_serving` (11 bảng `v_*` tổng hợp từ `iceberg.gold_local` + 6 bảng `forecast_*` từ `exports/forecast/`).
- Dashboard Streamlit (`serving/`) tách lớp dữ liệu thuần Python (`serving/app/services/`) khỏi giao diện (`serving/app/ui/`, `serving/app/pages/`), dùng cache 5 phút và logging xoay vòng để bảo vệ giới hạn RAM của Trino.
- Chi tiết: [Forecasting README](forecasting/README.md), [Serving README](serving/README.md).

## 3. Hạ tầng Docker Compose & Ngân sách tài nguyên

`compose.yaml` chạy trên bridge network nội bộ `tlcn-local` với **8 service lõi** và **1 service tùy chọn (`profiles: ["serving"]`)**:

| Service | Vai trò | RAM limit | CPU | Cổng host |
|---|---|---:|---:|---|
| `minio` | Object storage S3 (`s3://warehouse/`) | 512m | — | `127.0.0.1:9001` (Console) |
| `postgres` | Metadata Airflow & Ingestion | 256m | — | Nội bộ (`5432`) |
| `iceberg-rest` | Iceberg REST Catalog (SQLite backend) | 448m | — | Nội bộ (`8181`) |
| `trino` | Query engine SQL (`query.max-memory=192MB`, JVM `-Xmx768M`) | 1536m | 2 | `127.0.0.1:18080` |
| `runner` | PySpark API server (`spark_api_server.py`, driver `2g`) | 3072m | 2 | Nội bộ (`5005`) |
| `airflow-init` | Migrate DB, tạo bucket `warehouse` & user Admin | 768m | 1 | Chạy một lần |
| `airflow-scheduler` | Điều phối thực thi LocalExecutor | 1536m | 2 | Nội bộ |
| `airflow-webserver` | Giao diện web Airflow (1 worker) | 1024m | 1 | `127.0.0.1:8085` |
| `serving` *(profile)* | Dashboard Streamlit đa trang | 384m | 1 | `127.0.0.1:8501` |

Dữ liệu bền vững được lưu trong 4 named volumes: `tlcn-local_local_minio_data`, `tlcn-local_local_postgres_data`, `tlcn-local_local_catalog_data` và `tlcn-local_local_airflow_logs`.

## 4. Tổ chức thư mục mã nguồn

- `src/ingestion/`: Tầng nạp Raw → Bronze và quản lý metadata/lock/quarantine.
- `src/silver/`: Engine hợp đồng YAML, framework 5 bước và 10 module transformer cho 9 nguồn.
- `src/gold/`: DBML spec loader, dimensions, facts, DQ01–DQ18, publication & semantic views.
- `src/analytics/`: `client.py` (Trino HTTP read-only), `queries.py` (biên dịch SQL bind snapshot), `bi_serving.py` (đồng bộ 17 bảng phục vụ).
- `src/forecasting/`: Mart, metrics, naive, sarima, xgboost, challenger models, multi-horizon, summary và DQ19 audit.
- `jobs/`: Các script CLI mỏng gọi logic từ `src/`.
- `dags/`: 4 Airflow DAG điều phối tự động/thủ công.
- `serving/`: Ứng dụng Streamlit đóng gói Docker (`Dockerfile`, `requirements.txt`, `app/`).
