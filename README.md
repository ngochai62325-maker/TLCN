# TLCN Rice Lakehouse — Local Development Stack (`tlcn-local`)

Đồ án Data Engineering chạy local trên một Docker Compose duy nhất ([`compose.yaml`](compose.yaml)) với **Airflow**, **Apache Spark**, **Apache Iceberg (REST Catalog)**, **MinIO**, **PostgreSQL** và **Trino**.
Profile `local_nine` tích hợp **9 nguồn dữ liệu thực tế** từ Raw → Bronze (`iceberg.bronze.*`) → Silver (`iceberg.silver_local.*`).

Gold MVP gồm **8 physical dimensions, 9 physical facts và 4 version-controlled semantic SQL queries**, DAG manual `rice_lakehouse_gold_pipeline`. Giữ Trino 448/REST hiện hữu, không tạo catalog views. Xem [hướng dẫn chạy/demo](docs/gold/IMPLEMENTATION.md) và [trạng thái nghiệm thu thực tế](docs/gold/VALIDATION.md).

**Gold G12: GOLD_MVP_COMPLETE.** Hai Gold DagRuns SUCCESS; đủ 17 tables, 9-source reconciliation, DQ01–18, bốn semantic queries, publication/consumer và formal physical NOOP 17/17 tables PASS. Giữ Trino 448/512 MiB. Chi tiết và giới hạn vận hành tại [Gold validation](docs/gold/VALIDATION.md).

## Analytics và báo cáo local (Streamlit + Trino)

**Tầng báo cáo hiện hành là Dashboard Streamlit đa trang chạy trong Docker (`serving/`), đọc trực tiếp từ 17 bảng/view đã đồng bộ trong `iceberg.bi_serving` qua Trino** (11 bảng phục vụ Gold `v_*` + 6 bảng dự báo `forecast_*`) và đọc báo cáo kiểm định DQ19 read-only từ `exports/forecast/`. Bronze/Silver/Gold và các notebooks EDA được giữ nguyên.

```powershell
# Đồng bộ lại toàn bộ 17 bảng iceberg.bi_serving từ Gold & exports/forecast/:
python -m jobs.analytics.sync_bi_serving --verify

# Khởi động dịch vụ Streamlit (profile serving, cổng 127.0.0.1:8501):
docker compose --env-file .env.example --profile serving up -d serving
```

> Ghi chú: Nếu đã tạo file `.env`, thay `.env.example` bằng `.env`. Tầng xuất CSV cũ (`src/analytics/powerbi.py`, `jobs/analytics/export_powerbi.py`) đã tách khỏi luồng mặc định của DAG E2E (`export_powerbi=False`) nhưng vẫn giữ lại để bảo toàn 24 bài kiểm thử Gold publication fence.

## 1. Dịch vụ & Cổng Localhost

| Dịch vụ | URL / Endpoint | Tài khoản mặc định (`.env.example`) | Ghi chú |
|---|---|---|---|
| **Streamlit Dashboard** | `http://127.0.0.1:8501` | Không mật khẩu (local) | Profile `serving`; 8 trang phân tích Gold, dự báo 1–6T & DQ19 đọc từ `iceberg.bi_serving` |
| **Airflow UI** | `http://localhost:8085` | `AIRFLOW_ADMIN_USER=admin` / `AIRFLOW_ADMIN_PASSWORD=admin` | Bronze, Silver và Gold DAG; Gold manual và có admission gate |
| **MinIO Console** | `http://localhost:9001` | `MINIO_ROOT_USER=minioadmin` / `MINIO_ROOT_PASSWORD=minioadmin123` | Bucket `warehouse`: Iceberg và Gold publication metadata; Raw giữ local |
| **Trino Coordinator** | `http://localhost:18080` | Không mật khẩu (local header `X-Trino-User`) | Truy vấn SQL trực tiếp catalog `iceberg` |
| **PostgreSQL / Iceberg REST / Spark API** | Internal Docker network (`postgres:5432`, `iceberg-rest:8181`, `runner:5005`) | Cấu hình trong `.env` | Chỉ giao tiếp nội bộ trong bridge network của project `tlcn-local` |

> Sao chép [`.env.example`](.env.example) sang `.env` nếu muốn tùy chỉnh tài khoản hoặc cổng. File `.env` đã được `.gitignore` bảo vệ để không commit API keys cá nhân.

## 2. Vòng đời vận hành (Persistent Mode & Controlled Reset)

Tất cả thao tác vận hành đi qua bộ script PowerShell tại [`scripts/local_demo/`](scripts/local_demo/):

```powershell
# Kiểm tra cấu hình compose.yaml và 21 file Raw + nso/metadata.txt (không bật container):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/start.ps1 -CheckOnly

# Khởi động stack lần đầu hoặc mở lại stack hiện hữu (giữ nguyên dữ liệu & lịch sử):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/start.ps1

# Kiểm tra trạng thái container, RAM và readiness smoke check:
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/status.ps1 -Smoke

# Dừng stack an toàn (kiểm tra idle, pause DAGs, gửi tín hiệu dừng êm, giữ nguyên volumes):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/stop.ps1

# Xem kế hoạch reset (không xóa dữ liệu):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/reset.ps1

# Xóa toàn bộ dữ liệu local của project tlcn-local để chạy lại từ đầu (yêu cầu gõ DELETE tlcn-local):
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/local_demo/reset.ps1 -DeleteData
```

## 3. Quy trình cho người dùng cuối (1-Click, không cần gõ lệnh)

Sau khi hệ thống đã chạy xong DAG `rice_lakehouse_end_to_end_pipeline` ([`dags/dag_end_to_end_pipeline.py`](dags/dag_end_to_end_pipeline.py)), toàn bộ 17 bảng phân tích và dự báo đã được đồng bộ sẵn trong `iceberg.bi_serving` (và báo cáo DQ19 nằm tại `exports/forecast/`).

### 3.1. Xem Dashboard Streamlit (8 trang Gold, Dự báo 1–6T & DQ19)

1. Đảm bảo stack Lakehouse (đặc biệt là Trino) đang chạy bằng **[`Khoi_Dong_He_Thong.bat`](Khoi_Dong_He_Thong.bat)**.
2. Double-click file **[`Mo_Dashboard_Streamlit.bat`](Mo_Dashboard_Streamlit.bat)** ở thư mục gốc.
   - Script tự kiểm tra Docker Desktop, chạy `docker compose --profile serving up -d serving`, đợi dịch vụ sẵn sàng và tự mở trình duyệt tới `http://127.0.0.1:8501`.
3. Dashboard gồm 2 nhóm điều hướng với 8 trang tiếng Việt, bộ lọc dùng chung và nút tải CSV UTF-8-SIG trên các bảng chính.

> **Các file 1-click khác ở thư mục gốc:** [`Khoi_Dong_He_Thong.bat`](Khoi_Dong_He_Thong.bat), [`Dung_He_Thong.bat`](Dung_He_Thong.bat), [`Chay_Du_Bao_Gia_Gao.bat`](Chay_Du_Bao_Gia_Gao.bat).

### 3.2. Lệnh thủ công dành cho Developer / Debug (tùy chọn)

- Bật dịch vụ Streamlit thủ công:
  ```powershell
  docker compose --env-file .env.example --profile serving up -d serving
  ```
- Đồng bộ lại toàn bộ 17 bảng `iceberg.bi_serving` (11 view Gold + 6 bảng dự báo) và kiểm tra số dòng:
  ```powershell
  python -m jobs.analytics.sync_bi_serving --verify
  ```
- Chạy lại pipeline dự báo thủ công (1-bước & đa bước 1–6T Direct/Recursive kèm kiểm định DQ19):
  ```powershell
  python -m jobs.forecasting.run_pipeline --from mart --with-multi-horizon
  ```
- Xem chi tiết thêm trên Notebook: [`notebooks/forecasting/01_forecast_summary.ipynb`](notebooks/forecasting/01_forecast_summary.ipynb) và [`notebooks/forecasting/rice_price_forecasting_sarima.ipynb`](notebooks/forecasting/rice_price_forecasting_sarima.ipynb).

## 4. Tài liệu chi tiết

- [Hướng dẫn trình diễn & chạy E2E từ đầu](docs/silver/demo_guide.md)
- [Tổng quan tầng Silver & 9 nguồn dữ liệu](docs/silver/README.md)
- [Kiến trúc hệ thống & cơ chế bảo toàn dữ liệu](docs/silver/architecture.md)
- [Data Catalog: 9 nguồn, số dòng chuẩn, business keys & đơn vị](docs/silver/data_catalog.md)
- [Quy tắc làm sạch & chuẩn hóa dữ liệu (Cleaning Rules)](docs/silver/cleaning_rules.md)
- [Đặc tả Schema Bronze → Silver & Quarantine](docs/silver/schemas.md)
