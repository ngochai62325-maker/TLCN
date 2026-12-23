# Dự báo Giá Gạo Xuất Khẩu (1-Bước & Đa Bước 1–6T) & Kiểm định DQ19

Module dự báo nằm tại [`src/forecasting/`](../../src/forecasting/) và các CLI tại [`jobs/forecasting/`](../../jobs/forecasting/). Mục tiêu là dự báo giá gạo xuất khẩu **Việt Nam 5% tấm (World Bank, `wb_vn5_usd_t`, USD/tấn)** theo tháng.

## 1. Dữ liệu & Chia tập (Strict Chronological Split)

- **Chuỗi mục tiêu**: `wb_vn5_usd_t` (nguồn World Bank Pink Sheet trong tầng Gold).
- **Khoảng thời gian**: Tháng 01/2010 – 12/2025 (**192 tháng** trong `forecasting_mart.csv`):
  - **Train**: 2010-01 → 2022-12 (**156 tháng**).
  - **Test**: 2023-01 → 2025-12 (**36 tháng**), chia nhỏ thành giai đoạn cú sốc lệnh cấm xuất khẩu gạo Ấn Độ (**2023**: 12 tháng) và giai đoạn bình thường hóa (**2024–2025**: 24 tháng).
- **Phạm vi dự báo tương lai**: Tháng 01/2026 – 06/2026 (`h = 1..6`, gốc dự báo `202512`).

## 2. Năm mô hình so sánh

| Mã mô hình | Mô tả |
|---|---|
| `naive` | Baseline Random Walk (`ŷ_{t+h} = y_t`) |
| `sarima` | Mô hình chuỗi thời gian đơn biến (`order=(2,1,1)`, `seasonal=(0,0,0,12)`, `log`) |
| `xgb_base` | XGBoost chỉ dùng đặc trưng nội sinh (lags, rolling stats, mùa vụ) |
| `xgb_competitor` | XGBoost bổ sung giá đối thủ cạnh tranh (Thái Lan, Pakistan, Ấn Độ) |
| `sarimax_exog` | SARIMAX có biến ngoại sinh (`lag >= 1`) với tham số đóng băng sau khi fit trên Train |

## 3. Kết quả kiểm chứng chuẩn (Tập Test 2023–2025)

### 3.1. Dự báo 1-bước (`h = 1`, nguồn: [`exports/forecast/forecast_metrics.csv`](../../exports/forecast/forecast_metrics.csv))

| Mô hình | MAE (2023–2025) | RMSE (2023–2025) | MAPE (%) | MAE 2023 | MAE 2024–2025 |
|---|---:|---:|---:|---:|---:|
| **`sarimax_exog`** | **11.2085** | **14.9603** | **2.2391** | **14.0573** | 9.7841 |
| `xgb_competitor` | 12.4959 | 18.1833 | 2.5123 | 20.6726 | **8.4076** |
| `sarima` | 14.2891 | 18.4897 | 2.9757 | 19.5833 | 11.6420 |
| `naive` | 14.7094 | 20.1049 | 3.0078 | 18.2325 | 12.9479 |
| `xgb_base` | 15.6603 | 21.5661 | 3.1514 | 27.2125 | 9.8842 |

### 3.2. Dự báo đa bước Direct (`h = 1..6`, 2023–2025, nguồn: `multi_horizon_metrics.csv`)

| Chân trời (`h`) | `naive` MAE | `sarima` MAE | `xgb_base` MAE | `xgb_competitor` MAE | `sarimax_exog` MAE |
|---:|---:|---:|---:|---:|---:|
| `h = 1` | 14.71 | 14.29 | 15.66 | 12.50 | **11.21** |
| `h = 2` | 26.83 | 28.59 | 27.83 | 24.61 | **23.17** |
| `h = 3` | 39.88 | 44.43 | 39.53 | 37.97 | **36.69** |
| `h = 4` | 52.95 | 59.92 | **47.62** | 48.32 | 56.15 |
| `h = 5` | 65.53 | 73.27 | 59.43 | **54.24** | 67.48 |
| `h = 6` | 76.81 | 84.10 | 67.42 | **65.55** | 72.57 |

Toàn bộ kết quả so sánh chiến lược Direct vs Recursive và dự báo 01–06/2026 (kèm khoảng tin cậy 95%) nằm tại `exports/forecast/multi_horizon/` và được hiển thị trên trang 8 của Dashboard Streamlit.

## 4. Kiểm định chống rò rỉ dữ liệu thời gian (DQ19)

Cả 3 báo cáo JSON đều đạt **`PASS`**:
- [`exports/forecast/dq19_mart_report.json`](../../exports/forecast/dq19_mart_report.json): `0` lỗi leakage, `0` lỗi cờ lệnh cấm Ấn Độ, `0` lỗi `month_of_year`.
- [`exports/forecast/dq19_cross_audit_report.json`](../../exports/forecast/dq19_cross_audit_report.json):
  - `SARIMA` & `SARIMAX` đóng băng tham số (`refit=False`), `max_param_drift = 0.0`.
  - `TimeSeriesSplit` 5 fold mở rộng hoàn toàn nằm trong Train (2010–2022).
  - Kiểm thử phản thực (counterfactual perturbation): sai khác trước/tại thời điểm gây nhiễu đúng bằng **`0.0`**, sau thời điểm gây nhiễu thay đổi rõ rệt (`> 0`).
- [`exports/forecast/multi_horizon/dq19_multi_horizon_audit.json`](../../exports/forecast/multi_horizon/dq19_multi_horizon_audit.json):
  - Đảm bảo `gap = h - 1` cho `h = 1, 3, 6` (`leakage_free: true`).
  - Đối soát `h = 1` giữa Direct và Recursive trùng khớp (`max_diff = 0.0`).
  - Kiểm thử phản thực đều `PASS` cho cả Direct và Recursive ở `h = 1, 3, 6`.

## 5. Cách chạy lại & các artifact đầu ra

```powershell
# Chạy toàn bộ từ mart (1-bước + đa bước 1–6T + DQ19):
.\.venv-foundation\Scripts\python.exe -m jobs.forecasting.run_pipeline --from mart --with-multi-horizon

# Chạy từ Gold qua Trino:
.\.venv-foundation\Scripts\python.exe -m jobs.forecasting.run_pipeline --from gold --with-multi-horizon

# Đồng bộ 6 bảng dự báo vào iceberg.bi_serving:
.\.venv-foundation\Scripts\python.exe -m jobs.analytics.sync_bi_serving --forecasts-only --verify
```

Các file CLI riêng lẻ trong [`jobs/forecasting/`](../../jobs/forecasting/): `extract_gold_prices.py`, `build_forecasting_mart.py`, `run_naive_baseline.py`, `run_sarima.py`, `run_xgboost_models.py`, `run_challenger_models.py`, `summarize_forecasts.py`, `validate_model_predictions.py`, `audit_dq19_cross_check.py`, `run_multi_horizon.py`, `generate_feature_proofs.py`.

Sáu bảng Iceberg được đồng bộ lên `iceberg.bi_serving`:
- `forecast_predictions_1step` (180 dòng)
- `forecast_metrics_1step` (15 dòng)
- `forecast_multi_horizon_predictions` (2.160 dòng)
- `forecast_multi_horizon_metrics` (180 dòng)
- `forecast_future_2026` (60 dòng)
- `forecast_direct_vs_recursive` (90 dòng)
