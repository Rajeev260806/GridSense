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

---

## 4. Q3 Z-Score Anomaly Detector (`src/anomaly_detector.py`)

### Architecture & Pipeline Role
- **Execution Model**: `src/anomaly_detector.py` is implemented as an analytical **batch job** using DuckDB vectorized processing over Parquet partitions.
- **Streaming Pipeline Alignment**: The streaming equivalent of this stream-static join against `baseline_how` will be integrated into the PySpark Structured Streaming pipeline in **Phase 5**, consuming live Kafka micro-batches and writing real-time anomaly alerts to the HBase `alerts` table.

### 2017 Meter Reading Reconciliation (150 Buildings)
Because the Hour-of-Week baseline (`baseline_how`) is strictly constructed from 2016 data to prevent data leakage, anomaly detection is evaluated exclusively on **2017** data.

| Meter Type | Total 2017 Clean Lake Readings | No Baseline Row | Skipped: Zero / Null Std ($\sigma = 0$) | Evaluated Readings |
| :--- | :---: | :---: | :---: | :---: |
| **Electricity** | 1,217,683 | 0 | 0 | 1,217,683 |
| **Chilled Water** | 602,656 | 3,416 | 25,436 | 573,804 |
| **Steam** | 321,688 | 13,751 | 17,106 | 290,831 |
| **Hot Water** | 286,811 | 0 | 27,366 | 259,445 |
| **Gas** | 163,628 | 0 | 2,887 | 160,741 |
| **Water** | 77,532 | 0 | 7,169 | 70,363 |
| **Solar** | 25,830 | 0 | 0 | 25,830 |
| **Total** | **2,695,828** | **17,167** | **79,964** | **2,598,697** |

#### Reconciliation Proof & Audit Notes:
1. **Mathematical Reconciliation**:
   $$17,167 \text{ (no baseline)} + 79,964 \text{ (zero/null std)} + 2,598,697 \text{ (evaluated)} = 2,695,828 \text{ (total clean)}$$
   All readings are 100% accounted for across the three mutually exclusive categories.
2. **Readings with No Baseline Row (17,167 readings)**:
   - 5 secondary meter series at site `Peacock` (`Peacock_education_Jerome` steam, `Peacock_education_Diann` chilledwater & steam, `Peacock_education_Lillian` steam, `Peacock_education_Minnie` steam) started reporting in 2017 and have zero 2016 readings. Under the anti-leakage rule, `baseline_how` only contains 2016 data, so these series have no baseline row.
3. **Readings Skipped for Zero or Null Std (79,964 readings)**:
   - 1,578 hour-of-week slots across 17 secondary meter series in `baseline_how` exhibit zero or null variance ($\sigma = 0$ or `NULL`). To prevent division-by-zero errors (`NaN`/`Infinity`) and avoid generating false alarms on dormant meters, these slots are explicitly skipped (`b.std_reading IS NOT NULL AND b.std_reading > 0.0`).
4. **Resolution of the ~360k Electricity Gap**:
   - In earlier exploratory runs, DuckDB's 0-indexed `DAYOFWEEK` (0=Sunday .. 6=Saturday) paired with `(DAYOFWEEK - 1) * 24` produced negative HOW indices (-24 to -1) on Sundays, failing the join against baseline slots (0 to 167). Across 52 Sundays in 2016 (185,495 rows) and 53 Sundays in 2017 (176,166 rows), exactly **361,661 electricity readings ($\approx 360\text{k}$)** failed to match. Correcting the DuckDB expression to `DAYOFWEEK(e.ts) * 24 + HOUR(e.ts)` resolved this completely: **0 electricity readings are unjoined, 0 have zero standard deviation, and all 1,217,683 electricity readings in 2017 are fully evaluated**.

---

### Threshold Sensitivity Analysis & Selection
Standardized z-score formula:
$$z = \frac{\text{reading} - \mu_{\text{how}}}{\sigma_{\text{how}}}$$

Sensitivity across candidate thresholds on 2017 evaluated data (2,598,697 readings):

| Threshold ($|z|$) | Alert Count | Evaluated Readings | Alert Rate (%) |
| :---: | :---: | :---: | :---: |
| $|z| \ge 3.0$ | 284,935 | 2,598,697 | 10.965% |
| $|z| \ge 4.0$ | 180,829 | 2,598,697 | 6.958% |
| $|z| \ge 5.0$ | 123,799 | 2,598,697 | 4.764% |
| $|z| \ge 6.0$ | 92,526 | 2,598,697 | 3.560% |
| **$|z| \ge 13.0$ (Default)** | **25,656** | **2,598,697** | **0.987%** |

#### Why $|z| \ge 13.0$ is the Default Threshold:
- At $|z| \ge 3.0$, nearly 11% of all readings are flagged as anomalies.
- **Known Architectural Limitation (Seasonality Ignored)**: The hour-of-week profile aggregates all 52 weeks of 2016 into a single 168-hour weekly profile without seasonal stratification. Consequently, normal annual weather variations (e.g., peak summer chiller demand or winter space heating) produce persistent deviations from the whole-year mean. Setting the default threshold to **$|z| \ge 13.0$** flags **0.987%** of readings ($\le 1.0\%$), filtering out seasonal drift to highlight severe operational anomalies, equipment malfunctions, and meter failures.

---

### Top 10 Buildings by Alert Count (2017 at $|z| \ge 13.0$)

| Building ID | Primary Use | Total 2017 Readings | Alert Count ($|z| \ge 13.0$) | Alert Rate (%) |
| :--- | :--- | :---: | :---: | :---: |
| **Wolf_education_Bobby** | Education | 25,752 | 1,971 | 7.65% |
| **Bobcat_other_Timothy** | Other | 21,742 | 1,882 | 8.66% |
| **Wolf_assembly_Sallie** | Assembly | 25,851 | 1,547 | 5.98% |
| **Bobcat_education_Coleman** | Education | 25,080 | 1,157 | 4.61% |
| **Lamb_education_Robin** | Education | 17,154 | 923 | 5.38% |
| **Bull_education_Brandi** | Education | 8,671 | 914 | 10.54% |
| **Lamb_assembly_Delilah** | Assembly | 17,510 | 905 | 5.17% |
| **Bull_education_Olive** | Education | 26,025 | 890 | 3.42% |
| **Hog_public_Gerard** | Public Services | 17,484 | 881 | 5.04% |
| **Lamb_education_Junior** | Education | 16,813 | 843 | 5.01% |

---

### 2017 Meter Breakdown at Default Threshold ($|z| \ge 13.0$)

| Meter Type | Evaluated Readings | Total Alerts | High Spikes ($z \ge +13.0$) | Low Drops ($z \le -13.0$) | Alert Rate (%) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Electricity** | 1,217,683 | 11,879 | 11,626 | 253 | 0.976% |
| **Chilled Water** | 573,804 | 4,205 | 4,205 | 0 | 0.733% |
| **Gas** | 160,741 | 4,262 | 4,262 | 0 | 2.651% |
| **Solar** | 25,830 | 3,038 | 3,038 | 0 | 11.762% |
| **Water** | 70,363 | 1,957 | 1,957 | 0 | 2.781% |
| **Hot Water** | 259,445 | 244 | 123 | 121 | 0.094% |
| **Steam** | 290,831 | 70 | 70 | 0 | 0.024% |
| **Total** | **2,598,697** | **25,656** | **25,281** | **374** | **0.987%** |

---

### Hand-Recomputation Verification
- Automated test implemented in `tests/test_anomaly_detector.py` and built into `src/anomaly_detector.py`:
  - 5 random readings from 2017 are sampled across buildings and meters.
  - The baseline $\mu_{\text{how}}$ and $\sigma_{\text{how}}$ are fetched directly from `baseline_how`.
  - The z-score is recomputed by hand: $z = \frac{\text{reading} - \mu}{\sigma}$.
  - The assertion proves $\left| z_{\text{hand}} - z_{\text{detector}} \right| < 10^{-4}$ (100% precision match).
- Sinks: Persisted 25,655 alerts to `data/real_lake/alerts_history/` partitioned by `meter_type` and `year` in **1.35 seconds**.
