# TLCN Rice Lakehouse (`tlcn-local`)

Hệ thống Data Lakehouse cục bộ cho dữ liệu lúa gạo Việt Nam và toàn cầu, kết hợp **pipeline ETL Bronze → Silver → Gold**, **dự báo giá gạo xuất khẩu 1-bước & đa bước (1–6 tháng) kèm kiểm định chống rò rỉ DQ19**, và **Dashboard Streamlit đa trang chạy trong Docker (`serving/`)** đọc trực tiếp từ `iceberg.bi_serving` qua Trino.

## Luồng dữ liệu tổng thể

```text
Raw (9 nguồn, 21 file + nso/metadata.txt)
  └─> Bronze: iceberg.bronze.*              (Airflow + IngestionEngine + MinIO + PostgreSQL)
        └─> Silver: iceberg.silver_local.*  (Spark API + 9 YAML contracts, 1.414.527 quan sát, 17 dead_letters)
              └─> Gold: iceberg.gold_local.* (Star Schema: 8 dim + 9 fact + 4 semantic SQL, DQ01–DQ18)
                    ├─> Forecasting & DQ19: exports/forecast/ (Naive, SARIMA, XGBoost, SARIMAX, 1–6T & 2026)
                    └─> Serving: iceberg.bi_serving (11 bảng Gold v_* + 6 bảng dự báo forecast_*)
                          └─> Streamlit Dashboard (serving/, http://127.0.0.1:8501)
```

## Khởi động nhanh (1-Click trên Windows)

1. Khởi động hạ tầng Lakehouse (Airflow, Spark, Iceberg REST, MinIO, PostgreSQL, Trino):
   - Double-click [`Khoi_Dong_He_Thong.bat`](Khoi_Dong_He_Thong.bat) (hoặc chạy `scripts/local_demo/start.ps1`).
2. Mở Dashboard Streamlit (8 trang phân tích Gold, dự báo 1–6T & kiểm định DQ19):
   - Double-click [`Mo_Dashboard_Streamlit.bat`](Mo_Dashboard_Streamlit.bat).
   - Script tự kiểm tra Docker Desktop, bật container `serving` (`--profile serving`) và mở trình duyệt tại `http://127.0.0.1:8501`.
3. Chạy lại pipeline dự báo giá gạo (tùy chọn):
   - Double-click [`Chay_Du_Bao_Gia_Gao.bat`](Chay_Du_Bao_Gia_Gao.bat) (tự đồng bộ 6 bảng dự báo lên `iceberg.bi_serving` nếu Trino đang bật).
4. Dừng hệ thống an toàn (giữ nguyên toàn bộ dữ liệu trong Docker volumes):
   - Double-click [`Dung_He_Thong.bat`](Dung_He_Thong.bat).

> Ghi chú: Nếu chưa có file `.env`, hệ thống mặc định dùng [`.env.example`](.env.example).

## Dịch vụ & Cổng Localhost

| Dịch vụ | URL / Endpoint | Tài khoản mặc định (`.env.example`) | Ghi chú |
|---|---|---|---|
| **Streamlit Dashboard** | `http://127.0.0.1:8501` | Không mật khẩu (local) | Profile `serving`, `mem_limit: 384m`, đọc `iceberg.bi_serving` |
| **Airflow UI** | `http://127.0.0.1:8085` | `admin` / `admin` | Điều phối Bronze, Silver, Gold & E2E DAGs (manual) |
| **MinIO Console** | `http://127.0.0.1:9001` | `minioadmin` / `minioadmin123` | Bucket `warehouse` (Iceberg data & Gold manifest) |
| **Trino Coordinator** | `http://127.0.0.1:18080` | Header `X-Trino-User` | Truy vấn SQL catalog `iceberg` (`query.max-memory=192MB`) |
| **Nội bộ Docker** | `postgres:5432`, `iceberg-rest:8181`, `runner:5005` | Cấu hình qua `.env` | Chỉ giao tiếp trong bridge network `tlcn-local` |

## Cấu trúc mã nguồn

| Thư mục / Tệp | Vai trò |
|---|---|
| [`src/ingestion/`](src/ingestion/) | Adapter 9 nguồn Raw, `IngestionEngine`, `FullLoader`, ghi Bronze Iceberg & metadata PostgreSQL |
| [`src/silver/`](src/silver/) | Framework 5 bước, 9 transformer, DQ, cách ly `dead_letters` & Iceberg MERGE |
| [`src/gold/`](src/gold/) | Star Schema (`8 dim` + `9 fact`), DQ01–DQ18, publication manifest & semantic SQL |
| [`src/analytics/`](src/analytics/) | Client Trino read-only cho notebook EDA (`client.py`, `queries.py`) và tầng `bi_serving.py` |
| [`src/forecasting/`](src/forecasting/) | Forecasting mart, Naive, SARIMA, XGBoost, SARIMAX, đa bước 1–6T & kiểm định DQ19 |
| [`jobs/`](jobs/) | Entrypoints CLI cho Bronze validation, Silver Spark server, Gold, Analytics sync & Forecasting |
| [`dags/`](dags/) | 4 Airflow DAG: `ingestion`, `silver`, `gold` và `end_to_end` |
| [`serving/`](serving/) | Ứng dụng Streamlit 8 trang trong Docker (`services/` thuần Python, `ui/`, `pages/`) |
| [`contracts/silver/`](contracts/silver/) | 9 YAML contract thực thi cho tầng Silver |
| [`queries/`](queries/) | SQL semantic tầng Gold (`queries/gold/`) và SQL template EDA (`queries/analytics/`) |
| [`config/`](config/) | Registry 9 nguồn, manifest Raw chuẩn và metadata NSO v2 |
| [`scripts/`](scripts/) | Script vận hành `local_demo/*.ps1`, kiểm tra contract và chạy test Spark cô lập |
| [`notebooks/`](notebooks/) | 6 notebook EDA Gold (`analytics/`) và 2 notebook dự báo (`forecasting/`) |
| [`tests/`](tests/) | Unit tests (`tests/unit/`) và integration tests (`tests/integration/`) |
| [`compose.yaml`](compose.yaml) | Định nghĩa 8 service Lakehouse lõi + profile `serving` cho Streamlit |

## Tài liệu chi tiết

- [Kiến trúc hệ thống & tổ chức mã nguồn](docs/architecture.md)
- [Hướng dẫn vận hành, Airflow DAG, CLI & Kiểm thử](docs/operations.md)
- [Data Catalog tầng Silver (9 nguồn, số dòng chuẩn & khóa nghiệp vụ)](docs/silver/data_catalog.md)
- [Quy tắc làm sạch & chuẩn hóa tầng Silver](docs/silver/cleaning_rules.md)
- [Đặc tả Schema Bronze / Silver & Quarantine](docs/silver/schemas.md)
- [Đặc tả tầng Gold Star Schema (8 dim, 9 fact, 4 semantic SQL)](docs/gold/README.md)
- [Pipeline dự báo giá gạo 1–6T & kiểm định chống rò rỉ DQ19](docs/forecasting/README.md)
- [Tầng phục vụ `iceberg.bi_serving` & Dashboard Streamlit](docs/serving/README.md)
