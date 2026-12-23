# Tầng phục vụ `iceberg.bi_serving` & Dashboard Streamlit (`serving/`)

Dashboard Streamlit đa trang chạy trong Docker (`profiles: ["serving"]`, `mem_limit: 384m`, cổng `http://127.0.0.1:8501`), đọc trực tiếp **17 bảng Parquet/Iceberg** trong `iceberg.bi_serving` qua Trino và **3 báo cáo DQ19** (read-only) từ `exports/forecast/`.

## 1. Cấu trúc thư mục `serving/`

```text
serving/
├── Dockerfile                     # Python slim nhẹ (không cài ML packages)
├── requirements.txt               # streamlit, trino, pandas, plotly
└── app/
    ├── .streamlit/config.toml     # Cấu hình giao diện & server Streamlit
    ├── main.py                    # Entrypoint st.navigation (2 nhóm, 8 trang) + sidebar health
    ├── config.py                  # ServingConfig đọc từ biến môi trường
    ├── logging_utils.py           # Logging xoay vòng thuần Python + tạo error_id
    ├── services/                  # Lớp truy vấn thuần Python (KHÔNG import streamlit)
    │   ├── db.py                  # Kết nối Trino & health check 17 bảng
    │   └── queries.py             # Parameterized SQL & whitelist tên bảng/cột
    ├── ui/                        # Wrapper tích hợp Streamlit
    │   ├── cache.py               # @st.cache_resource & @st.cache_data(ttl=300)
    │   ├── components.py          # Biểu đồ Plotly (tiêu đề nội bộ tự wrap), KPI, tải CSV UTF-8-SIG
    │   └── error_boundary.py      # Bắt lỗi trang an toàn, ghi log và hiện mã lỗi thân thiện
    └── pages/                     # 8 trang dashboard tiếng Việt
```

## 2. Ánh xạ 17 bảng `iceberg.bi_serving` → 8 trang Dashboard

| Trang | Tệp | Bảng / nguồn dữ liệu |
|---|---|---|
| 1. Tổng quan Lakehouse | [`01_overview.py`](../../serving/app/pages/01_overview.py) | Kiểm kê 17 bảng + KPI từ `v_nso_national_annual`, `v_wb_benchmark`, `v_trade_vn_bilateral`, `forecast_future_2026` |
| 2. Sản xuất Lúa VN (NSO) | [`02_nso_vietnam.py`](../../serving/app/pages/02_nso_vietnam.py) | `v_nso_national_annual`, `v_nso_national_seasonal`, `v_nso_reported_yield`, `v_nso_provincial` |
| 3. Sản xuất Toàn cầu (FAO) | [`03_fao_global.py`](../../serving/app/pages/03_fao_global.py) | `v_fao_production` |
| 4. Cân đối Cung – Cầu | [`04_supply_balance.py`](../../serving/app/pages/04_supply_balance.py) | `v_sua_components`, `v_usda_psd` |
| 5. Giá Quốc tế & Nội địa | [`05_prices.py`](../../serving/app/pages/05_prices.py) | `v_wb_benchmark`, `v_usda_price_reference`, `v_vn_quote` |
| 6. Thương mại Song phương VN | [`06_trade.py`](../../serving/app/pages/06_trade.py) | `v_trade_vn_bilateral` |
| 7. Dự báo 1-bước | [`07_forecast_1step.py`](../../serving/app/pages/07_forecast_1step.py) | `forecast_predictions_1step`, `forecast_metrics_1step` |
| 8. Đa bước 1–6T, 2026 & DQ19 | [`08_forecast_multi_horizon.py`](../../serving/app/pages/08_forecast_multi_horizon.py) | `forecast_multi_horizon_predictions`, `forecast_multi_horizon_metrics`, `forecast_future_2026`, `forecast_direct_vs_recursive` + 3 JSON DQ19 |

## 3. Quy ước thiết kế chính

- **Tách biệt tầng dịch vụ**: `serving/app/services/` và `serving/app/logging_utils.py` hoàn toàn **thuần Python** (không import `streamlit`) để dễ kiểm thử và tái sử dụng.
- **Bảo vệ bộ nhớ Trino**: Kết nối dùng `@st.cache_resource`, kết quả truy vấn cache 5 phút (`@st.cache_data(ttl=300)`) kèm nút xóa cache thủ công trên sidebar.
- **Biểu đồ Plotly ổn định**: Mọi biểu đồ đi qua `render_plotly_chart()` để giữ tiêu đề bên trong biểu đồ, tự động ngắt dòng và tăng `margin.t` tránh đè chữ.
- **Xuất dữ liệu**: Các bảng chính hỗ trợ tải CSV (`UTF-8-SIG` tương thích Excel tiếng Việt).
- **Chống lỗi & truy vết**: `run_page_safely()` bắt ngoại lệ ở từng trang, ghi stack trace vào `logs/serving/serving.log` và trả về `error_id` gọn trên UI.

## 4. Biến môi trường

| Biến | Mặc định (`compose.yaml` / `config.py`) | Ý nghĩa |
|---|---|---|
| `TRINO_HOST` | `trino` | Hostname Trino coordinator |
| `TRINO_PORT` | `8080` | Cổng HTTP/HTTPS Trino |
| `TRINO_HTTP_SCHEME` | `http` | Giao thức kết nối (`http` / `https`) |
| `TRINO_CATALOG` | `iceberg` | Catalog Trino |
| `TRINO_SCHEMA` | `bi_serving` | Schema chứa 17 bảng phục vụ |
| `TRINO_USER` | `tlcn_streamlit` | Header user gửi tới Trino |
| `FORECAST_AUDIT_DIR` | `/data/forecast` | Đường dẫn mount read-only chứa 3 file DQ19 JSON |
| `SERVING_LOG_LEVEL` | `INFO` | Mức log (`DEBUG`/`INFO`/`WARNING`/`ERROR`) |
| `SERVING_LOG_DIR` | `/var/log/tlcn-serving` | Thư mục ghi log (mount từ `./logs/serving`) |
| `SERVING_SHOW_ERROR_DETAILS` | `0` | Đặt `1` để hiện traceback trực tiếp khi debug |

## 5. Triển khai Cloud độc lập

Để demo online không cần bật Docker/Trino cục bộ, một bản triển khai độc lập (hỗ trợ DuckDB/Parquet snapshot + Trino tùy chọn) được tách tại repository riêng: `https://github.com/rrnydhvv/tlcn-rice-dashboard` (dùng cho Streamlit Community Cloud).
