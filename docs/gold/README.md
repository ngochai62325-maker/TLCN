# Tầng Gold — Canonical Star Schema (`gold-20261025.1`)

Tầng Gold lưu tại namespace **`iceberg.gold_local`**, chuyển đổi từ 9 bảng `iceberg.silver_local` thành **17 bảng vật lý** (**8 dimensions + 9 facts**) kèm **4 semantic SQL queries** kiểm soát phiên bản tại [`queries/gold/`](../../queries/gold/).

## 1. Cấu trúc Star Schema

### 1.1. Tám bảng Dimension (`iceberg.gold_local.dim_*`)

| Bảng | Độ mịn (Grain) |
|---|---|
| `dim_source_system` | Một trong 9 dataset chuẩn `local_nine` |
| `dim_year` | Một năm dương lịch hợp lệ |
| `dim_month` | Một tháng dương lịch (`YYYYMM`) |
| `dim_date` | Một ngày dương lịch (`YYYYMMDD`) |
| `dim_source_geography` | Định danh địa lý theo nguồn (bảo toàn mã/nhãn gốc M49, NSO, USDA) |
| `dim_source_product` | Định danh sản phẩm theo nguồn (`CPC 0113`, `23161.02`, `Rice, Milled`, ...) |
| `dim_observation_type` | Chỉ tiêu / element / attribute và đơn vị chuẩn hóa |
| `dim_price_series` | Chuỗi giá gốc (World Bank, USDA Yearbook, IPSARD/thitruongnongsan) |

### 1.2. Chín bảng Fact (`iceberg.gold_local.fact_*`)

| Bảng | Nguồn Silver chính |
|---|---|
| `fact_fao_production_observation` | `faostat_production` (lúa `CPC 0113`) |
| `fact_fao_sua_observation` | `faostat_supply_utilization` (gạo `CPC 23161.02`) |
| `fact_fao_trade_observation` | `faostat_trade` (thương mại song phương) |
| `fact_usda_psd_observation` | `usda_psd` (niên vụ `market_year` / `crop_year`) |
| `fact_price_monthly` | `worldbank_pinksheet` + nhánh tháng `faostat_monthly_price` |
| `fact_fao_price_annual` | Nhánh năm `faostat_monthly_price` |
| `fact_usda_price_reference` | `usda_rice_yearbook` |
| `fact_vn_market_quote_daily` | `thitruongnongsan` |
| `fact_nso_observation` | `nso_rice_statistics` (13 bảng `V06.12`–`V06.24`) |

Tổng cộng tầng Gold bảo toàn **1.414.527 quan sát** khớp 1-1 với tầng Silver.

### 1.3. Bốn Semantic SQL Queries (`queries/gold/`)
- [`vw_fao_production_yield.sql`](../../queries/gold/vw_fao_production_yield.sql): Diện tích, sản lượng, năng suất báo cáo & năng suất ghép cặp hợp lệ.
- [`vw_nso_source_observations.sql`](../../queries/gold/vw_nso_source_observations.sql): Quan sát NSO kèm ngữ cảnh bảng nguồn, mùa vụ và cấp địa lý.
- [`vw_sua_supported_balance.sql`](../../queries/gold/vw_sua_supported_balance.sql): Các thành phần cân đối cung–cầu FAO SUA.
- [`vw_trade_reported_unit_values.sql`](../../queries/gold/vw_trade_reported_unit_values.sql): Khối lượng, giá trị và đơn giá xuất/nhập khẩu ghép cặp hợp lệ.

## 2. Nguyên tắc phân tích bắt buộc (Guardrails)

1. **Không cộng dồn chỉ tiêu không cộng được (`NEVER_SUM` / `NO_SUM_OVER_TIME`)**: Không tính tổng năng suất (`yield`), đơn giá (`price`), tỷ lệ xay xát (`Milling Rate`), hoặc tồn kho (`Opening/Ending Stocks`) qua nhiều năm.
2. **Tỷ số tính theo tổng ghép cặp (Ratio of Sums)**:
   - Năng suất gia quyền (`kg/ha`) = `1000 * SUM(paired_production_t) / SUM(paired_area_ha)` trên đúng tập dòng có cả tử và mẫu hợp lệ (`paired_valid = true`).
   - Đơn giá xuất/nhập khẩu (`USD/tonne`) = `SUM(paired_value_usd) / SUM(paired_quantity_t)` trên đúng tập dòng có mẫu số `> 0`.
3. **NSO cấp tỉnh/vùng (`V06.13`, `V06.15`, `V06.16`, `V06.24`)**: Nhóm theo `source_geography_key` (không nhóm mù theo `geography_key`) để tránh tách/lẫn phạm vi bảng nguồn.
4. **Không trộn hai hệ thống cân đối cung–cầu**: FAO SUA dùng **năm dương lịch**, còn USDA PSD dùng **niên vụ (`market_year`)**; luôn hiển thị riêng.
5. **Tách chiều thương mại**: Luôn phân tách `export` và `import`, không cộng gộp kim ngạch hai chiều.
6. **Phân biệt `NULL` biểu thị thiếu dữ liệu với số `0` thực sự**: Không điền `0` vào quan sát vắng mặt.

## 3. Kiểm soát chất lượng & Publication

- `src/gold/quality.py` chạy các cổng kiểm định chặn **DQ01–DQ18** (khóa chính/ngoại, va chạm hash K1, đơn vị chuẩn hóa, đối soát multiset hai chiều với Silver, đặc biệt là partition theo năm/reporter cho `faostat_trade` để giữ trong RAM Trino).
- Sau khi toàn bộ bảng và semantic query PASS, `src/gold/pipeline.py` phát hành manifest bất biến lên MinIO (`s3://warehouse/...`). Khi chạy lại với cùng đầu vào, code, mapping và SQL hash, pipeline trả về `NOOP`.

## 4. Tệp đặc tả & sơ đồ được giữ tại thư mục này

- [`dim_fact_v3.dbml`](dim_fact_v3.dbml): Đặc tả DBML chuẩn (được [`src/gold/spec.py`](../../src/gold/spec.py) và [`src/gold/pipeline.py`](../../src/gold/pipeline.py) nạp & hash khi chạy).
- [`source_to_gold_mapping.csv`](source_to_gold_mapping.csv): Bảng ánh xạ đầy đủ từng cột Silver → Gold (kiểm tra tĩnh bằng [`scripts/validate_gold_contracts.py`](../../scripts/validate_gold_contracts.py)).
- [`rice_lakehouse_gold_v1.drawio`](rice_lakehouse_gold_v1.drawio) và [`rice_lakehouse_gold_v1_monochrome.drawio`](rice_lakehouse_gold_v1_monochrome.drawio): Sơ đồ ERD Star Schema.
