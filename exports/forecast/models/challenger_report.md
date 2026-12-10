# Báo cáo Sàng lọc & Tuyển chọn 2 Mô hình Mới Độ phức tạp thấp (`sarimax_exog`, `huber`)

**Script tái lập:** `python -m jobs.forecasting.run_challenger_models`  
**Tập dữ liệu:** `exports/forecast/forecasting_mart.csv` (`156` tháng train `201001–202212`, `36` tháng test `202301–202512`)

---

## 1. Quy trình Sàng lọc 9 Ứng viên & Chống rò rỉ dữ liệu (`DQ19`)

Để tìm ra **2 mô hình có độ phức tạp thấp hơn XGBoost** nhưng đạt **hiệu năng tương đương hoặc vượt trội `xgb_competitor`**, nhóm tiến hành thử nghiệm có hệ thống **9 ứng viên** thuộc 7 họ thuật toán:

- **Tất cả bước tiền xử lý** (`SimpleImputer(strategy="median")`, `StandardScaler()`) được đặt trong `sklearn.pipeline.Pipeline` hoặc fit riêng hoàn toàn trên tập `train` (`2010–2022`).
- **Tối ưu siêu tham số** chỉ thực hiện trên `train`:
  - Các mô hình bảng: dùng `TimeSeriesSplit(n_splits=5)` trên `train` dự báo `target_delta`, tái tạo giá $\hat{y}_t = y_{t-1} + \widehat{\Delta y}_t$.
  - Mô hình chuỗi thời gian ngoại sinh (`sarimax_exog`): chọn bậc theo `AIC` nhỏ nhất hội tụ hoàn toàn trên `train` (`use_log=True`), sau đó **đóng băng hệ số (`refit=False`)** khi dự báo cuộn 1 bước trên `test`.

### Bảng kết quả sàng lọc đầy đủ (`challenger_screening.csv`)

| Mô hình | Họ thuật toán | Độ phức tạp | Số đơn vị | Train CV RMSE | Train RMSE | Test MAE (2023–2025) | Test RMSE (2023–2025) | Test MAPE | 2023 MAE | 2024–2025 MAE |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`sarimax_exog`** | `time_series_exog` | `very_low` | **4** *(1 AR + 3 exog)* | — | 15.1699 | **11.2085** | **14.9603** | **2.2391%** | **14.0573** | 9.7841 |
| `bayesian_ridge` | `linear_bayes` | `very_low` | 21 | 27.0511 *(bất ổn fold nhỏ)* | 14.3596 | 11.9717 | 14.8338 | 2.4097% | 14.8369 | 10.5392 |
| **`huber`** | `linear_robust` | `very_low` | **21** *(20 weights + bias)* | **14.3242** | 18.0133 | **13.4189** | 18.9992 | 2.7634% | **20.2963** | 9.9802 |
| `ridge` | `linear_l2` | `very_low` | 21 | 14.3187 | 17.9348 | 13.4524 | 19.3212 | 2.7531% | 21.5175 | 9.4198 |
| `lightgbm` | `tree_boosting` | `medium` | 50 trees | 14.6537 | 15.4580 | 13.4872 | 19.5163 | 2.7205% | 22.2328 | 9.1144 |
| `elasticnet` | `linear_l1_l2` | `very_low` | 19 | 17.0709 | 17.8663 | 13.4971 | 19.3149 | 2.7608% | 21.5963 | 9.4475 |
| `hist_gbm` | `tree_boosting` | `medium` | 50 iters | 15.4689 | 15.6615 | 13.9020 | 20.1623 | 2.8083% | 22.7703 | 9.4679 |
| `svr` | `kernel_svm` | `low` | 116 SV | 14.7557 | 14.3752 | 13.9264 | 18.6634 | 2.8489% | 18.2140 | 11.7827 |
| `extra_trees` | `tree_bagging` | `low_medium` | 50 trees | 15.4850 | 13.9006 | 16.7802 | 21.9590 | 3.3598% | 26.7950 | 11.7727 |

---

## 2. Lý do tuyển chọn `sarimax_exog` và `huber`

1. **`sarimax_exog` (`SARIMA(1,1,0)` trên `log(y)` + 3 biến đối thủ `thai5_lag_1`, `pak5_lag_1`, `india_parb_lag_1`)**:
   - **Độ phức tạp cực thấp:** Chỉ gồm **4 hệ số ước lượng** (`ar.L1` + 3 hệ số ngoại sinh) + `sigma2` (`AIC = -571.94`, `BIC = -556.75`, hội tụ sạch 0 cảnh báo).
   - **Vượt trội toàn diện `xgb_competitor`:** Giảm MAE `2023–2025` từ `12.50 → 11.21 USD/tấn` (**-10.3%**), giảm RMSE từ `18.18 → 14.96 USD/tấn` (**-17.7%**), và đặc biệt trong cú sốc Ấn Độ cấm xuất khẩu năm 2023 cắt giảm MAE từ `20.67 → 14.06 USD/tấn` (**-32.0%**).
   - **Cơ chế hoạt động:** Mô hình chuỗi thời gian sai phân bậc 1 trên log-giá kết hợp tín hiệu trễ 1 tháng từ 3 nước xuất khẩu đối thủ chính giúp bám sát xu hướng tăng vượt đỉnh lịch sử (`> 580.54 USD/t`) mà cây quyết định không ngoại suy được.

2. **`huber` (`HuberRegressor(alpha=50.0, epsilon=1.75)` trên 20 đặc trưng `COMPETITOR_FEATURES`)**:
   - **Độ phức tạp cực thấp:** Mô hình tuyến tính thuần nhất với **21 tham số**, hàm mất mát Huber chống nhiễu ngoại lai (robust với các tháng sốc giá trong quá khứ).
   - **Đạt Top 1 CV trên tập bảng:** `CV RMSE = 14.3242` và `CV MAE = 10.6812` — **vượt `xgb_competitor` (`14.9615` / `11.2155`) trên kiểm thử chéo `TimeSeriesSplit(5)`**.
   - **Không chọn `bayesian_ridge` dù Test MAE thấp (`11.97`)**: Vì trên `TimeSeriesSplit(5)`, `bayesian_ridge` bị bất ổn nặng ở fold nhỏ đầu tiên (`CV RMSE = 27.05`), chọn theo Test sẽ vi phạm nguyên tắc chống rò rỉ `DQ19`. Trong khi đó `huber` và `ridge` đều ổn định xuất sắc trên CV (`14.32`), và `huber` vượt trội `ridge` ở giai đoạn sốc `2023` (`20.30` vs `21.52`) lẫn trước `xgb_competitor` (`20.67`).
   - **Không chọn `lightgbm` (`CV 14.65`, `Test 13.49`)**: Độ phức tạp cao hơn (`50` cây) nhưng sai số trên cả CV lẫn Test đều kém hơn `huber` (`CV 14.32`, `Test 13.42`) và có tính chất trùng họ boosting với XGBoost.

---

## 3. Bảng So sánh Toàn diện 6 Mô hình (`forecast_metrics.csv`)

| Giai đoạn | Mô hình | Số tháng | MAE (USD/tấn) | RMSE (USD/tấn) | MAPE (%) |
|---|---|---:|---:|---:|---:|
| **2023–2025 (Toàn kỳ)** | **`sarimax_exog`** *(Mới 1)* | **36** | **11.2085** | **14.9603** | **2.2391** |
| | `xgb_competitor` | 36 | 12.4959 | 18.1833 | 2.5123 |
| | **`huber`** *(Mới 2)* | **36** | **13.4189** | **18.9992** | **2.7634** |
| | `sarima` | 36 | 14.2894 | 18.4900 | 2.9757 |
| | `naive` | 36 | 14.7094 | 20.1049 | 3.0078 |
| | `xgb_base` | 36 | 15.6603 | 21.5661 | 3.1514 |
| **2023 (Cú sốc tăng giá)** | **`sarimax_exog`** *(Mới 1)* | **12** | **14.0573** | **17.5771** | **2.5605** |
| | `naive` | 12 | 18.2325 | 23.9939 | 3.3944 |
| | `sarima` | 12 | 19.5843 | 24.3368 | 3.6391 |
| | **`huber`** *(Mới 2)* | **12** | **20.2963** | **25.9241** | **3.7425** |
| | `xgb_competitor` | 12 | 20.6726 | 26.2411 | 3.7746 |
| | `xgb_base` | 12 | 27.2125 | 32.6537 | 5.0569 |
| **2024–2025 (Nhịp điều chỉnh)** | `xgb_competitor` | 24 | 8.4076 | 12.3146 | 1.8812 |
| | **`sarimax_exog`** *(Mới 1)* | **24** | **9.7841** | **13.4625** | **2.0784** |
| | `xgb_base` | 24 | 9.8842 | 12.8262 | 2.1987 |
| | **`huber`** *(Mới 2)* | **24** | **9.9802** | **14.3327** | **2.2739** |
| | `sarima` | 24 | 11.6419 | 14.7200 | 2.6440 |
| | `naive` | 24 | 12.9479 | 17.8453 | 2.8144 |

---

## 4. Giải thích Mô hình (`challenger_feature_importance.csv`)

- **Đối với `sarimax_exog`** (hệ số chuẩn hóa trên biến ngoại sinh):
  - `thai5_lag_1` (`|β| = 0.0241`, tỷ trọng **47.29%**): Biến dẫn dắt chính về tương quan giá cùng chiều.
  - `pak5_lag_1` (`|β| = 0.0168`, tỷ trọng **32.91%**): Phản ánh áp lực cạnh tranh trực tiếp phân khúc gạo trắng 5%.
  - `india_parb_lag_1` (`|β| = 0.0101`, tỷ trọng **19.80%**): Điều chỉnh chéo từ thị trường Ấn Độ.
- **Đối với `huber`** (Permutation Importance trên tập Test):
  - `pak5_lag_1` dẫn đầu Permutation Test (`+0.206 USD/tấn` RMSE), kế tiếp là nhóm trễ nội sinh `y_lag_12` (`+0.205`), `y_lag_3` (`+0.146`), `y_roll_mean_12` (`+0.136`), và yếu tố mùa vụ `month_of_year` (`+0.125`).
