# 04: Features & Models — Machine Learning Demand Forecasting

> **In short:**  
> 1. We trained machine learning models to predict building energy consumption for two operational horizons: 1-hour ahead and 24-hours (day-ahead).  
> 2. On the 1-hour task, a simple persistence heuristic ($\hat{y}_t = y_{t-1}$) beat both Linear Regression and Random Forest due to extreme autocorrelation ($R^2 = 0.9910$).  
> 3. On the day-ahead task, Random Forest cut RMSE by 68% over the yesterday baseline ($R^2 = 0.9661$), though the yesterday baseline still achieved a slightly better MAE on normal days.

---

## 1. Feature Engineering: What Features We Used and Why

Energy consumption in buildings is governed by two physical realities: **human schedules** (when people enter, turn on lights, and run equipment) and **outdoor weather** (how hard heating and air conditioning systems must work).

We engineered 8 features across 2,459,981 rows of data:

| Feature Name | Type | Description | Physical Rationale |
| :--- | :--- | :--- | :--- |
| `hour` | Integer (0–23) | Hour of the day | Captures diurnal schedule (low baseload at 03:00, peak operations at 14:00). |
| `dayofweek` | Integer (1–7) | Day of the week | Captures weekend vs. weekday commercial schedules (offices empty on Sunday). |
| `month` | Integer (1–12) | Month of the year | Captures broad seasonal weather cycles (summer cooling vs. winter heating). |
| `airTemperature` | Float (°C) | Outdoor air temperature | Primary driver of cooling and heating energy demand. |
| `rel_humidity` | Float (%) | Relative humidity | Derived via August-Roche-Magnus formula; drives latent AC cooling load. |
| `lag_1` | Float (kWh) | Consumption 1 hour ago ($y_{t-1}$) | Immediate momentum and serial autocorrelation (used *only* in hourly models). |
| `lag_24` | Float (kWh) | Consumption 24 hours ago ($y_{t-24}$) | Daily periodicity (what the building used at this exact hour yesterday). |
| `lag_168` | Float (kWh) | Consumption 168 hours ago ($y_{t-168}$) | Weekly periodicity (what the building used at this exact hour last week). |

---

## 2. Train, Validation, and Test Splits

To evaluate our models fairly, we strictly separated our data by time:

```
[--------------------- 2016 ---------------------] [--------- 2017 ---------]
[   Train: Jan 1 – Oct 31   ] [ Val: Nov 1 – Dec 31 ] [  Test: Jan 1 – Dec 31  ]
     (1,048,703 rows)              (213,628 rows)           (1,197,650 rows)
```

1. **Training Set (Jan 1, 2016 – Oct 31, 2016; 1,048,703 rows)**: Used by Spark ML to learn model coefficients and decision tree split boundaries.
2. **Validation Set (Nov 1, 2016 – Dec 31, 2016; 213,628 rows)**: Used to tune hyperparameters, compare model architectures, and check for overfitting.
3. **Test Set (Jan 1, 2017 – Dec 31, 2017)**: Completely locked away until final evaluation. Evaluated on:
   - Full 150-building fleet: **1,197,650 rows**.
   - 135 buildings maintaining $\ge 80\%$ completeness throughout 2017: **1,155,737 rows**.

---

## 3. The Anti-Leakage Rule (Explained Simply)

**Data leakage** happens when information from the future accidentally contaminates a model during training, making its accuracy look falsely impressive on paper while failing in production.

GridSense enforces a strict anti-leakage rule:
1. **Strict Temporal Partitioning**: 2016 data is used for training and baselines; 2017 data is strictly reserved for testing. The statistical baseline (`baseline_how`) was calculated **exclusively from 2016 data**.
2. **Calendar-Anchored Lags**: Many beginners create lag features by simply shifting a column down by 1 row in a spreadsheet. This causes severe leakage if a sensor drops out! For example, if a meter was offline for 10 hours, shifting down by 1 row accidentally gives the model a reading from 11 hours ago, treating it as if it happened 1 hour ago.
3. **DuckDB Timestamp Interval Joins**: To prevent this, GridSense creates lags using exact timestamp interval joins:
   ```sql
   LEFT JOIN clean_long l1 
     ON e.building_id = l1.building_id 
    AND e.ts = l1.ts + INTERVAL 1 HOUR
   ```
   If a reading 1 hour ago is missing, `lag_1` is genuinely `NULL`, completely preventing temporal contamination.

---

## 4. The Models & Baselines

We evaluated two machine learning models and compared each against a standard operational baseline:

1. **1-Hour Persistence Baseline ($\hat{y}_{t} = y_{t-1}$)**: Predicts that the next hour will be identical to the previous hour.
2. **Yesterday Baseline ($\hat{y}_{t} = y_{t-24}$)**: Predicts that tomorrow at 2:00 PM will be identical to today at 2:00 PM.
3. **PySpark ML Linear Regression**: A linear model with elastic net regularization learning global weights for temperatures, calendar flags, and lags.
4. **PySpark ML Random Forest Regressor**: An ensemble of 20 decision trees (depth 8) learning non-linear interactions between weather and schedules.

---

## 5. Verified Score Table (`results/forecast_scores.csv`)

The following metrics are loaded directly from [`results/forecast_scores.csv`](file:///d:/GridSense/results/forecast_scores.csv):

| Horizon | Model / Baseline | Evaluation Split | MAE | RMSE | $R^2$ | Key Finding |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- |
| **Hourly (1-Step Ahead)** | **Persistence Baseline ($\hat{y}_t = y_{t-1}$)** | **Test 2017 (All 150)** | **7.78** | **28.21** | **0.9910** | **Wins overall! Beats both ML models.** |
| | Linear Regression (w/ `lag_1`) | Validation (Nov–Dec 2016) | 7.91 | 20.02 | 0.9950 | High validation fit. |
| | Linear Regression (w/ `lag_1`) | Test 2017 (All 150) | 8.37 | 29.67 | 0.9900 | Close to persistence, but doesn't beat it. |
| | Linear Regression (w/ `lag_1`) | Test 2017 ($\ge 80\%$ complete) | 8.50 | 30.16 | 0.9898 | Filtered fleet subset. |
| | Random Forest (w/ `lag_1`) | Validation (Nov–Dec 2016) | 14.32 | 37.36 | 0.9827 | Tree discretization penalty. |
| | Random Forest (w/ `lag_1`) | Test 2017 (All 150) | 15.42 | 40.27 | 0.9816 | Underperforms on pooled scale variance. |
| | Random Forest (w/ `lag_1`) | Test 2017 ($\ge 80\%$ complete) | 15.61 | 40.51 | 0.9817 | Filtered fleet subset. |
| **Day-Ahead (24-Step Ahead)** | **Yesterday Baseline ($\hat{y}_t = y_{t-24}$)** | **Test 2017 (All 150)** | **17.07** | 170.43 | 0.6714 | **Best MAE**, but catastrophic RMSE on schedule shifts. |
| | Linear Regression (no `lag_1`) | Validation (Nov–Dec 2016) | 18.97 | 41.32 | 0.9788 | Strong validation fit. |
| | Linear Regression (no `lag_1`) | Test 2017 (All 150) | 21.79 | 144.87 | 0.7625 | **Severe degradation**: $R^2$ collapses from 0.979 to 0.7625. |
| | Linear Regression (no `lag_1`) | Test 2017 ($\ge 80\%$ complete) | 21.87 | 147.64 | 0.7563 | Filtered fleet subset. |
| | **Random Forest (no `lag_1`)** | **Validation (Nov–Dec 2016)** | 19.81 | 49.35 | 0.9697 | Stable tree splits. |
| | **Random Forest (no `lag_1`)** | **Test 2017 (All 150)** | 20.94 | **54.77** | **0.9661** | **Best day-ahead stability**: cuts RMSE by 68%! |
| | **Random Forest (no `lag_1`)** | **Test 2017 ($\ge 80\%$ complete)** | 21.03 | **54.33** | **0.9670** | Highly consistent out-of-sample score. |

---

## 6. Honest Explanations & Model Caveats

An honest engineering report highlights where models fail, not just where they succeed:

### Caveat 1: Why Persistence Beats Machine Learning on 1-Hour Forecasts
In building energy systems, hourly consumption has extreme **serial autocorrelation** ($r \approx 0.99$). A building using 50 kWh right now is almost guaranteed to use approximately 50 kWh in the next 60 minutes. 
Because the 1-hour persistence heuristic simply copies $y_{t-1}$, it has zero parameters and zero model variance. Both Linear Regression ($\text{MAE} = 8.37$) and Random Forest ($\text{MAE} = 15.42$) add slight prediction noise that causes them to lose to the simple baseline ($\text{MAE} = 7.78, R^2 = 0.9910$).

### Caveat 2: The Pooled Scale Penalty on Random Forests
Notice that Random Forest has a much worse MAE (15.42) than Linear Regression (8.37) on the hourly task. Why?
We trained a single **pooled model** across all 150 buildings simultaneously without one-hot building ID columns. The buildings range in physical size from tiny offices consuming 0.5 kWh to massive research centers consuming >500 kWh. Because decision trees group data into discrete rectangular leaves, a single leaf node often averages together small and medium facilities, introducing systematic error.

### Caveat 3: The Day-Ahead MAE vs. RMSE Tradeoff
On day-ahead forecasts (where `lag_1` is excluded because the operator cannot know tomorrow afternoon's prior hour), Random Forest is the clear winner on variance reduction:
- It slashes **RMSE from 170.43 down to 54.77** (a 68% reduction in error variance) and raises $R^2$ from 0.6714 to **0.9661**.
- However, the yesterday baseline still achieved a lower **MAE** (17.07 for yesterday vs. 20.94 for Random Forest). On normal, predictable days, copying yesterday's curve is very accurate; but when a holiday occurs or equipment switches off, yesterday's baseline makes massive errors (blowing up the RMSE). Random Forest provides grid stability by avoiding those catastrophic errors.

### Caveat 4: The Collapse of Day-Ahead Linear Regression
Day-ahead Linear Regression suffered from severe model instability: its $R^2$ collapsed from **0.9788 on validation down to 0.7625 on 2017 test data** ($\text{RMSE} = 144.87$). 
Because a global linear regression fits a single hyperplane across all 150 buildings, it is extremely vulnerable to large-magnitude commercial facilities that underwent operational shifts in 2017.
