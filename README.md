# TLCN Rice Lakehouse — Local Development Stack (`tlcn-local`)

Đồ án Data Engineering chạy local trên một Docker Compose duy nhất ([`compose.yaml`](compose.yaml)) với **Airflow**, **Apache Spark**, **Apache Iceberg (REST Catalog)**, **MinIO**, **PostgreSQL** và **Trino**.
Profile `local_nine` tích hợp **9 nguồn dữ liệu thực tế** từ Raw → Bronze (`iceberg.bronze.*`) → Silver (`iceberg.silver_local.*`).

Gold MVP gồm **8 physical dimensions, 9 physical facts và 4 version-controlled semantic SQL queries**, DAG manual `rice_lakehouse_gold_pipeline`. Giữ Trino 448/REST hiện hữu, không tạo catalog views. Xem [hướng dẫn chạy/demo](docs/gold/IMPLEMENTATION.md) và [trạng thái nghiệm thu thực tế](docs/gold/VALIDATION.md).

**Gold G12: GOLD_MVP_COMPLETE.** Hai Gold DagRuns SUCCESS; đủ 17 tables, 9-source reconciliation, DQ01–18, bốn semantic queries, publication/consumer và formal physical NOOP 17/17 tables PASS. Giữ Trino 448/512 MiB. Chi tiết và giới hạn vận hành tại [Gold validation](docs/gold/VALIDATION.md).

## Analytics và báo cáo local — 06/11/2026

**Streamlit Dashboard đã ngừng vĩnh viễn. Power BI Desktop Free là công cụ reporting hiện hành.** Bronze/Silver/Gold và sáu notebooks EDA được giữ; Python chỉ xuất CSV từ một published Gold batch qua Analytics allowlist/read gate. Không cần Power BI Pro hoặc cloud publication để tự dựng/lưu report local.

```powershell
python -m jobs.analytics.build_powerbi_marts
```

**DATA_MARTS_POWERBI_COMPLETE (đã bỏ Trang 1 Tổng quan).** Tám subject marts/10 CSV nghiệp vụ (kèm `fact_overview.csv` trong bundle để đối soát manifest), năm trang report nghiệp vụ tiếng Việt (`p01`–`p05`), 14 bảng semantic model (gồm bảng thuần `KeyMeasures` chứa 169 measures) và 55 DAX checks trong `validation.dax`. Report thật đã Save As/mở lại tại `powerbi/TLCN_Rice_Analytics.pbix` (local, Git-ignored); mở bằng `Invoke-Item .\powerbi\TLCN_Rice_Analytics.pbix`. Source PBIP/TMDL/PBIR ở `powerbi/`. Dữ liệu là extract, không tự live refresh với Gold. [Cách dùng/refresh](docs/powerbi/REPORT_IMPLEMENTATION.md) · [Nghiệm thu](docs/powerbi/REPORT_VALIDATION.md) · [Mart design](docs/analytics/DATA_MART_DESIGN.md) · [EDA findings lịch sử](docs/analytics/EDA_FINDINGS.md). Default exporter v1 bốn CSV vẫn được giữ.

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

## 3. Quy trình sau khi chạy xong DAG E2E (Power BI & Dự báo)

DAG `rice_lakehouse_end_to_end_pipeline` ([`dags/dag_end_to_end_pipeline.py`](dags/dag_end_to_end_pipeline.py)) chạy lần lượt `Bronze -> Silver -> Gold -> export_marts`. Ở bước cuối `export_marts`, hệ thống đã tự xuất sẵn dữ liệu ra thư mục `exports/` trên máy host:

- **Power BI:** 1 thư mục bundle mới trong `exports/powerbi/<batch>_<timestamp>_<hash>/` (11 CSV + `export_manifest.json`).
- **Dự báo (Forecasting):** `exports/forecast/gold_prices_monthly.csv`, `exports/forecast/forecasting_mart.csv` và `exports/forecast/dq19_mart_report.json`.

### 3.1. Cập nhật & xem báo cáo Power BI

Power BI dùng chế độ **CSV Import** (không live-query từ Gold), nên cần trỏ report sang bundle mới nhất:

```powershell
# 1. Lấy đường dẫn bundle mới nhất và kiểm tra toàn vẹn
$bundle = (Get-ChildItem .\exports\powerbi -Directory | Sort-Object LastWriteTime -Descending | Select-Object -First 1).FullName
echo $bundle
python -m jobs.analytics.export_powerbi --verify "$bundle"

# 2. Mở Power BI Desktop
Invoke-Item .\powerbi\TLCN_Rice_Analytics.pbix
```

Trong Power BI Desktop:
1. Vào **Home → Transform data → Edit parameters**.
2. Đổi parameter **`ExportFolder`** sang đường dẫn `$bundle` vừa in ra (dùng chung 1 parameter cho toàn bộ bảng, không sửa path từng CSV).
3. Chọn **OK → Close & Apply → Refresh** để nạp dữ liệu mới cho 5 trang (`p01`–`p05`), sau đó bấm **Save**.

> Nếu cần xuất lại Power BI marts thủ công mà không chạy lại DAG, dùng `python -m jobs.analytics.build_powerbi_marts`. Chi tiết xem tại [hướng dẫn Power BI](docs/powerbi/REPORT_IMPLEMENTATION.md).

### 3.2. Chạy pipeline Dự báo giá gạo (Forecasting)

Task `export_marts` mới chỉ tạo `forecasting_mart.csv`, chưa chạy huấn luyện/dự báo mô hình. Để chạy trọn bộ **Naive Baseline → SARIMA → XGBoost → tổng hợp biểu đồ/chỉ số → kiểm tra chéo DQ19**:

```powershell
# Chạy từ forecasting_mart.csv vừa được DAG E2E xuất ra
python -m jobs.forecasting.run_pipeline --from mart

# (Tùy chọn) Dùng --from raw-csv để build lại mart từ gold_prices_monthly.csv,
# hoặc --from gold để trích xuất lại trực tiếp từ Trino/Gold
```

Kết quả được lưu trong `exports/forecast/`:
- **Tổng hợp dự báo & chỉ số:** `exports/forecast/forecast_predictions.csv`, `exports/forecast/forecast_metrics.csv`.
- **Chi tiết từng mô hình:** `exports/forecast/models/` (`naive_*`, `sarima_*`, `xgb_*`, `xgb_report.md`).
- **Biểu đồ đánh giá & Feature Importance:** `exports/forecast/summary/fig0`–`fig4*.png`.
- **Báo cáo kiểm tra chất lượng DQ19:** `exports/forecast/dq19_cross_audit_report.json`.
- **Xem trực quan trên Notebook:** [`notebooks/forecasting/01_forecast_summary.ipynb`](notebooks/forecasting/01_forecast_summary.ipynb) và [`notebooks/forecasting/rice_price_forecasting_sarima.ipynb`](notebooks/forecasting/rice_price_forecasting_sarima.ipynb).

## 4. Tài liệu chi tiết

- [Hướng dẫn trình diễn & chạy E2E từ đầu](docs/silver/demo_guide.md)
- [Tổng quan tầng Silver & 9 nguồn dữ liệu](docs/silver/README.md)
- [Kiến trúc hệ thống & cơ chế bảo toàn dữ liệu](docs/silver/architecture.md)
- [Data Catalog: 9 nguồn, số dòng chuẩn, business keys & đơn vị](docs/silver/data_catalog.md)
- [Quy tắc làm sạch & chuẩn hóa dữ liệu (Cleaning Rules)](docs/silver/cleaning_rules.md)
- [Đặc tả Schema Bronze → Silver & Quarantine](docs/silver/schemas.md)
