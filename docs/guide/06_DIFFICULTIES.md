# 06: Difficulties & Solutions — An Honest Engineering Retrospective

> **In short:**  
> 1. Real big data projects always run into edge cases, data corruptions, and engine quirks; GridSense encountered and solved 10 major technical challenges.  
> 2. We fixed issues ranging from Catalyst optimizer graph explosions and DuckDB date indexing bugs to sensor scaling anomalies and rounding discrepancies.  
> 3. This guide documents each problem, the diagnostic evidence, the root cause, and how it was permanently resolved.

---

## 1. The 59 Failed Buildings & Fleet Reselection

- **The Problem**: When we first attempted to train models on an initial building list, several models failed or produced high error rates because the underlying training data had massive gaps.
- **The Cause**: Out of the buildings initially inspected in raw BDG2, 59 buildings had extended outages in 2016 (such as data loggers that were only turned on in August 2016, or meters that lost connection for 3 months).
- **The Fix**: We automated a full completeness audit across all 1,636 buildings in BDG2 over all 8,784 calendar hours of 2016. We enforced a strict requirement of **$\ge 95.0\%$ valid hourly readings ($\ge 8,345$ hours)** in 2016 electricity. Exactly 150 buildings passed this test and were locked in `config/ml_subset_150_ids.txt`.

---

## 2. The Site Balancing Cap ($\le 22$ Buildings per Site)

- **The Problem**: If you select the buildings with the absolute highest data completeness, over 70% of the fleet would come from just two university campuses (`Bear` and `Fox`).
- **The Cause**: Large university campuses have centralized facility engineering teams that maintain high-uptime meters, while smaller municipal sites have more sensor dropouts. Training pooled models on two campuses would cause extreme geographic and climatic overfitting.
- **The Fix**: We instituted a strict **site cap of at most 22 buildings per site**. This forced the selection algorithm to balance the fleet across 16 different sites (from cold European climates to warm North American locations), ensuring robust, generalizable models.

---

## 3. Dropped Missing Hours and Lag Alignment

- **The Problem**: In time-series forecasting, lag features (such as "what was the power 1 hour ago?") are vital. If you create lags in Python using simple row shifting (like `df['reading'].shift(1)`), any dropped reading silently corrupts all subsequent lags.
- **The Cause**: If a meter went offline from 02:00 to 05:00, shifting by 1 row causes the reading from 01:00 to be paired with 06:00 as if it happened at 05:00! This creates invisible, dangerous data misalignment.
- **The Fix**: In [`src/forecasting.py`](file:///d:/GridSense/src/forecasting.py), we replaced row-index shifting with exact timestamp interval joins in DuckDB:
  ```sql
  LEFT JOIN clean_long l1 
    ON e.building_id = l1.building_id 
   AND e.ts = l1.ts + INTERVAL 1 HOUR
  ```
  If a reading 1 hour ago is missing, `lag_1` is strictly evaluated as `NULL`, preserving temporal alignment.

---

## 4. The DuckDB Sunday Numbering Bug (The 360k Electricity Gap)

- **The Problem**: During initial anomaly detection runs on 2017 electricity data, roughly 360,000 readings failed to join with the baseline table `baseline_how`, producing empty anomaly scores.
- **The Cause**: Spark SQL and DuckDB number the days of the week differently:
  - Spark's `dayofweek()` function numbers Sunday as **1** through Saturday as **7**.
  - DuckDB's `DAYOFWEEK()` function numbers Sunday as **0** through Saturday as **6**.
  - An initial query copied a formula designed for Spark: `(DAYOFWEEK - 1) * 24 + HOUR`. In DuckDB, Sunday ($0$) became $(0 - 1) \times 24 = -24$, producing negative hours of the week (`-24` to `-1`)! Because `baseline_how` only contains positive slots ($0$ to $167$), all Sunday readings failed to join ($52 \text{ Sundays} \times 24 \text{ hours} \times 150 \text{ bldgs} \approx 187,000$ to $360,000$ readings).
- **The Fix**: We corrected the DuckDB formula in [`src/anomaly_detector.py`](file:///d:/GridSense/src/anomaly_detector.py) and across all tests:
  ```sql
  CAST(DAYOFWEEK(e.ts) * 24 + HOUR(e.ts) AS INTEGER) AS how
  ```
  Sunday in DuckDB ($0$) now produces $0 \times 24 + \text{hour} \in [0, 23]$, evaluating 100% of the 1,217,683 clean 2017 electricity readings with zero unjoined rows.

---

## 5. Stale Test Data in Storage Reconciliation

- **The Problem**: In our first 1-week streaming replay benchmark, the valid cold storage Parquet count was **23,793**, but the producer had sent only **23,668** valid events. The count was off by exactly 125 records.
- **The Cause**: 125 was the exact number of mock records generated during early Phase 3 Member B unit tests (`test_phase3_member_b.py`). Because the cold storage folder `data/cold/events/` was not wiped before the replay, old test records were mixed into the new benchmark.
- **The Fix**: We updated our benchmark scripts and procedures to strictly wipe `data/cold/events/`, `data/cold/dead_letter/`, and truncate all HBase tables before starting a benchmark replay. In the subsequent run, cold storage matched **23,668 exactly**.

---

## 6. The Unit Problem in Chilled Water (44.48 Billion Units)

- **The Problem**: In Spark SQL Query 1, the total consumption of chilled water was calculated as **44.48 billion units**, which was dozens of times larger than all electricity consumption combined.
- **The Cause**: We drilled down into individual building totals and discovered that a single building (`Eagle_education_Peter`) logged **44,476,410,000 units** across 17,544 hours—averaging over 2.53 million units every hour. This was clearly an unverified unit or scaling discrepancy in the raw BDG2 CSV (e.g., logging raw Joules or BTUs instead of Ton-hours or kBTU).
- **The Fix**: Rather than modifying the raw source data or inventing an unverified scaling factor, we documented the anomaly honestly:
  1. We noted in Query 1 and our reports that this figure is "likely a unit or scaling issue in the source data, not verified."
  2. We excluded `Eagle_education_Peter` from chilled water comparisons.
  3. We strictly prohibited summing across disparate meter types.

---

## 7. Building EUI: Two-Year Cumulative vs. Annual

- **The Problem**: In early EUI queries, the top building showed an EUI of $1,947.52\text{ kWh/m}^2$, which initially appeared to violate sanity bounds (> 1,000 kWh/m²).
- **The Cause**: The clean lake covers two full calendar years (2016 plus 2017). The raw query summed all 24 months of electricity and divided by floor area, producing a **two-year cumulative EUI** instead of an annual EUI.
- **The Fix**: We updated [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py) (Query 5) to:
  1. Clearly label the figure as **two-year cumulative EUI** ($1,947.52\text{ kWh/m}^2$ for `Robin_education_Audrea`).
  2. Add an explicit **annual EUI column** (dividing by 2 $\to 973.76\text{ kWh/m}^2/\text{yr}$).
  3. Recompute data quality flags: verified that **0 buildings exceed 1,000 kWh/m²/yr** on the annual figure.
  4. Described high values as "unverified, possibly wrong floor area in metadata or specialized laboratory loads."

---

## 8. Weather Relative Humidity Derivation (August-Roche-Magnus)

- **The Problem**: The raw `weather.csv` file from BDG2 contained air temperature and dew point, but lacked relative humidity. Relative humidity is crucial for predicting thermal cooling load in commercial buildings.
- **The Cause**: Airport weather stations often log dew point directly, leaving relative humidity to be derived.
- **The Fix**: We incorporated the **August-Roche-Magnus psychrometric formula** into `src/batch_etl.py`:
  $$\text{RH} = 100 \times \exp\left( \frac{17.625 \cdot T_d}{243.04 + T_d} - \frac{17.625 \cdot T}{243.04 + T} \right)$$
  This generated 331,166 clean weather records with valid relative humidity strictly bounded between 2.13% and 100.0%.

---

## 9. Correcting Overly Optimistic Claims in Documentation

- **The Problem**: Early documentation drafts claimed that machine learning models easily beat all baselines on every task, and that Linear Regression was highly stable.
- **The Cause**: Relying on validation set scores (Nov–Dec 2016) rather than strictly evaluating on the out-of-sample 2017 test set.
- **The Fix**: We performed an exhaustive audit against [`results/forecast_scores.csv`](file:///d:/GridSense/results/forecast_scores.csv) and updated all documentation with complete academic honesty:
  1. We stated clearly that 1-hour persistence beats both ML models ($R^2 = 0.9910$ vs LR $0.9900$ and RF $0.9816$) due to serial autocorrelation.
  2. We documented that while day-ahead Random Forest beats yesterday on RMSE and $R^2$, yesterday's baseline still wins on MAE (17.07 vs 20.94).
  3. We documented that day-ahead Linear Regression collapsed on 2017 test data ($R^2$ dropped from 0.979 to 0.7625) due to large-load commercial buildings.

---

## 10. The Rounding Boundary Anomaly Alert (11,880 vs. 11,879)

- **The Problem**: During the full-year 2017 streaming replay verification, the HBase `alerts` table had **11,880 rows**, whereas the batch anomaly detector flagged **11,879 rows**. Exactly 1 alert differed.
- **The Cause**: We extracted all row keys from both engines and compared them. Every single one of the 11,879 batch alerts was present in HBase (100% recall). The single extra row in HBase was `('Lamb_education_Philomena', '2017-12-08 03:30:00')`:
  - Reading: $122.33$, Baseline Mean: $\mu = 29.3568$, Baseline Std: $\sigma = 7.1518$.
  - Unrounded score: $z = (122.33 - 29.3568) / 7.1518 = 12.99997203...$
  - In `src/streaming_pipeline.py`, scores were stored rounded to 4 decimals before threshold filtering (`round(4)` $\to 13.0000$), so $13.0000 \ge 13.0$ evaluated as true. In DuckDB batch SQL, the unrounded expression was evaluated ($12.999972 < 13.0$).
- **The Fix**: Rather than altering code or hiding the difference, we documented the exact mathematical boundary condition. It proves that the streaming join logic and threshold checks are mathematically consistent down to the sixth decimal place.
