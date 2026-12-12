# TLCN Rice Lakehouse — Local Development Stack (`tlcn-local`)

Đồ án Data Engineering chạy local trên một Docker Compose duy nhất ([`compose.yaml`](compose.yaml)) với **Airflow**, **Apache Spark**, **Apache Iceberg (REST Catalog)**, **MinIO**, **PostgreSQL** và **Trino**.
Profile `local_nine` tích hợp **9 nguồn dữ liệu thực tế** từ Raw → Bronze (`iceberg.bronze.*`) → Silver (`iceberg.silver_local.*`).

Gold MVP gồm **8 physical dimensions, 9 physical facts và 4 version-controlled semantic SQL queries**, DAG manual `rice_lakehouse_gold_pipeline`. Giữ Trino 448/REST hiện hữu, không tạo catalog views. Xem [hướng dẫn chạy/demo](docs/gold/IMPLEMENTATION.md) và [trạng thái nghiệm thu thực tế](docs/gold/VALIDATION.md).

**Gold G12: GOLD_MVP_COMPLETE.** Hai Gold DagRuns SUCCESS; đủ 17 tables, 9-source reconciliation, DQ01–18, bốn semantic queries, publication/consumer và formal physical NOOP 17/17 tables PASS. Giữ Trino 448/512 MiB. Chi tiết và giới hạn vận hành tại [Gold validation](docs/gold/VALIDATION.md).

## Analytics và báo cáo local — 06/11/2026

**Streamlit Dashboard đã ngừng vĩnh viễn. Power BI Desktop Free là công cụ reporting hiện hành.** Bronze/Silver/Gold và sáu notebooks EDA được giữ; Python chỉ xuất CSV từ một published Gold batch qua Analytics allowlist/read gate. Không cần Power BI Pro hoặc cloud publication để tự dựng/lưu report local.

```powershell
python -m jobs.analytics.export_powerbi
```

**DATA_MARTS_POWERBI_COMPLETE (đã bỏ Trang 1 Tổng quan).** Tám subject marts/10 CSV nghiệp vụ (kèm `fact_overview.csv` trong bundle để đối soát manifest), năm trang report nghiệp vụ tiếng Việt (`p01`–`p05`), 14 bảng semantic model (gồm bảng thuần `KeyMeasures` chứa 169 measures) và 55 DAX checks trong `validation.dax`. Report thật đã Save As/mở lại tại `powerbi/TLCN_Rice_Analytics.pbix` (local, Git-ignored); mở bằng `Invoke-Item .\powerbi\TLCN_Rice_Analytics.pbix`. Source PBIP/TMDL/PBIR ở `powerbi/`. Dữ liệu là extract, không tự live refresh với Gold. [Cách dùng/refresh](docs/powerbi/REPORT_IMPLEMENTATION.md) · [Nghiệm thu](docs/powerbi/REPORT_VALIDATION.md) · [Mart design](docs/analytics/DATA_MART_DESIGN.md) · [EDA findings lịch sử](docs/analytics/EDA_FINDINGS.md).

## 1. Dịch vụ & Cổng Localhost

| Dịch vụ | URL / Endpoint | Tài khoản mặc định (`.env.example`) | Ghi chú |
|---|---|---|---|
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

Sau khi hệ thống đã chạy xong DAG `rice_lakehouse_end_to_end_pipeline` ([`dags/dag_end_to_end_pipeline.py`](dags/dag_end_to_end_pipeline.py)), toàn bộ dữ liệu phân tích và dự báo đã nằm sẵn trong `exports/powerbi/` và `exports/forecast/`.

### 3.1. Xem & cập nhật báo cáo Power BI (gồm cả Dự báo giá gạo)

Người dùng cuối **không cần gõ lệnh**, không cần tìm thư mục hash hay sửa `ExportFolder`:

1. Double-click file **[`Mo_Bao_Cao_PowerBI.bat`](Mo_Bao_Cao_PowerBI.bat)** ở thư mục gốc.
   - Script tự kiểm tra nếu có dữ liệu giá gạo mới chưa dự báo thì tự chạy pipeline dự báo trên máy host.
   - Tự bật máy chủ cục bộ (`http://127.0.0.1:18090` qua [`scripts/serve_powerbi.py`](scripts/serve_powerbi.py)) trỏ sẵn vào bản export mới nhất và tự mở [`powerbi/Rice_Analytics_v2.pbip`](powerbi/Rice_Analytics_v2.pbip).
2. Trong Power BI Desktop, bấm nút **Refresh** (Làm mới) để nạp dữ liệu mới nhất cho cả 6 trang (`p01`–`p05` phân tích & `p06` Dự báo giá gạo), sau đó bấm **Save**.

> **Các file 1-click khác ở thư mục gốc:** [`Khoi_Dong_He_Thong.bat`](Khoi_Dong_He_Thong.bat), [`Dung_He_Thong.bat`](Dung_He_Thong.bat), [`Chay_Du_Bao_Gia_Gao.bat`](Chay_Du_Bao_Gia_Gao.bat).

### 3.2. Lệnh thủ công dành cho Developer / Debug (tùy chọn)

- Bật server Power BI thủ công: `python scripts/serve_powerbi.py --open`
- Kiểm tra toàn vẹn bundle mới nhất:
  ```powershell
  $bundle = (Get-ChildItem .\exports\powerbi -Directory | Sort-Object LastWriteTime -Descending | Select-Object -First 1).FullName
  python -m jobs.analytics.export_powerbi --verify "$bundle"
  ```
- Chạy lại pipeline dự báo thủ công (6 mô hình **Naive → SARIMA → SARIMAX → Huber → XGBoost → tổng hợp & kiểm tra chéo DQ19**):
  ```powershell
  python -m jobs.forecasting.run_pipeline --from mart
  ```
- Xem chi tiết thêm trên Notebook: [`notebooks/forecasting/01_forecast_summary.ipynb`](notebooks/forecasting/01_forecast_summary.ipynb) và [`notebooks/forecasting/rice_price_forecasting_sarima.ipynb`](notebooks/forecasting/rice_price_forecasting_sarima.ipynb).

## 4. Tài liệu chi tiết

- [Hướng dẫn trình diễn & chạy E2E từ đầu](docs/silver/demo_guide.md)
- [Tổng quan tầng Silver & 9 nguồn dữ liệu](docs/silver/README.md)
- [Kiến trúc hệ thống & cơ chế bảo toàn dữ liệu](docs/silver/architecture.md)
- [Data Catalog: 9 nguồn, số dòng chuẩn, business keys & đơn vị](docs/silver/data_catalog.md)
- [Quy tắc làm sạch & chuẩn hóa dữ liệu (Cleaning Rules)](docs/silver/cleaning_rules.md)
- [Đặc tả Schema Bronze → Silver & Quarantine](docs/silver/schemas.md)
