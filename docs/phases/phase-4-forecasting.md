# Phase 4: Machine Learning Forecasting & Anomaly Detection

## 1. Overview
Phase 4 implements pooled machine learning forecasting across the **150 ML forecasting buildings** for electricity, along with real-time stream-static z-score anomaly detection against `baseline_how`.

---

## 2. Model Architecture & Pipeline Specifications
- **Script**: `src/forecasting.py`
- **Scope**: Pooled models across 150 buildings, electricity meter only.
- **Feature Pipeline**:
  - Temporal features: `hour` (0–23), `dow` (1–7), `month_val` (1–12).
  - Weather features: `airTemperature` and `rel_humidity` (Magnus psychrometric $17.625 / 243.04$).
  - Lag features: `lag_1` (1h), `lag_24` (24h / yesterday), `lag_168` (168h / 7d).
  - **Temporal Integrity Rule**: Lags are generated strictly using timestamp intervals (`ts = lag_ts + INTERVAL X HOUR`), avoiding row shift artifacts on non-contiguous data where missing hours are dropped.
- **Dataset Partitioning**:
  - **Train**: Jan 1 – Oct 31, 2016 (1,048,703 samples).
  - **Validation**: Nov 1 – Dec 31, 2016 (213,628 samples).
  - **Test (All 150)**: Full year 2017 (1,197,650 samples).
  - **Test (>=80% 135 Buildings)**: Full year 2017 filtered to buildings with >=80% data completeness (1,155,737 samples).
- **Model Algorithms**: Native PySpark ML `LinearRegression` and `RandomForestRegressor` (no external libraries).

---

## 3. Evaluation Results & Honest Analysis

| Model / Baseline | Evaluation Split | MAE (kWh) | RMSE (kWh) | R² |
| :--- | :--- | :---: | :---: | :---: |
| **Baseline Persistence (t-1)** | Test 2017 All | 7.7831 | 28.2120 | 0.9910 |
| **Linear Regression (Hourly: w/ lag_1)** | Val Nov-Dec 16 | 7.9061 | 20.0206 | 0.9950 |
| **Linear Regression (Hourly: w/ lag_1)** | Test 2017 All | 8.3721 | 29.6747 | 0.9900 |
| **Linear Regression (Hourly: w/ lag_1)** | Test 2017 >=80% | 8.4982 | 30.1555 | 0.9898 |
| **Random Forest (Hourly: w/ lag_1)** | Val Nov-Dec 16 | 14.3183 | 37.3553 | 0.9827 |
| **Random Forest (Hourly: w/ lag_1)** | Test 2017 All | 15.4228 | 40.2731 | 0.9816 |
| **Random Forest (Hourly: w/ lag_1)** | Test 2017 >=80% | 15.6131 | 40.5064 | 0.9817 |
| **Baseline Yesterday (t-24)** | Test 2017 All | 17.0747 | 170.4300 | 0.6714 |
| **Linear Regression (Day-Ahead: no lag_1)** | Val Nov-Dec 16 | 18.9665 | 41.3246 | 0.9788 |
| **Linear Regression (Day-Ahead: no lag_1)** | Test 2017 All | 21.7867 | 144.8711 | 0.7625 |
| **Linear Regression (Day-Ahead: no lag_1)** | Test 2017 >=80% | 21.8691 | 147.6392 | 0.7563 |
| **Random Forest (Day-Ahead: no lag_1)** | Val Nov-Dec 16 | 19.8110 | 49.3489 | 0.9697 |
| **Random Forest (Day-Ahead: no lag_1)** | Test 2017 All | 20.9393 | 54.7730 | 0.9661 |
| **Random Forest (Day-Ahead: no lag_1)** | Test 2017 >=80% | 21.0344 | 54.3285 | 0.9670 |

### Key Findings & Limitations
1. **Hourly Persistence Dominance**:
   - Models trained with `lag_1` do **not** beat the naive 1-hour persistence baseline (`MAE = 7.78` vs. Linear Regression `8.37` and Random Forest `15.42`). Hourly energy consumption exhibits strong serial autocorrelation where the most recent reading is the single strongest predictor.
2. **Random Forest Pooled Scale Disadvantage**:
   - Random Forest underperforms compared to Linear Regression primarily because of **pooled scale differences across buildings**: building load magnitudes range across orders of magnitude (from small facilities at ~0.5 kWh to large complexes at >500 kWh). Because building ID is explicitly omitted as a feature, decision trees partition splits across global magnitude thresholds, causing variance and bias across buildings of disparate baseline scales.
3. **Day-Ahead Model Performance vs. Yesterday Baseline**:
   - The day-ahead models beat the "yesterday" baseline on RMSE and R² but **not on MAE**: yesterday baseline achieves MAE of `17.07`, whereas Random Forest achieves `20.94` and Linear Regression achieves `21.79`.
   - Day-ahead Linear Regression dropped from R² `0.979` on validation (Nov–Dec 2016) to `0.76` on 2017 test data, indicating that it is unstable on a few large-load buildings; this was not investigated further. In contrast, Random Forest day-ahead stabilizes variance significantly better on 2017 (RMSE `54.77` vs. `144.87` for Linear Regression and `170.43` for the yesterday baseline; R² `0.9661` vs. `0.6714`).
