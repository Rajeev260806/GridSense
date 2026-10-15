# 05: Results & Statistics — Empirical Findings & Verification

> **In short:**  
> 1. GridSense processed 5,694,410 clean lake rows across 158 buildings with 0.0000 discrepancy between Spark SQL and DuckDB across all 8 meter streams.  
> 2. The anomaly detector flagged 25,655 alerts (0.987%) across 2017 using a calibrated threshold of $|z| \ge 13.0$ to overcome the baseline's lack of seasonal awareness.  
> 3. The full-year streaming replay processed 1,218,383 events through Kafka, Spark, and HBase at 4,230.5 events/sec with 100% integer conservation.

---

## 1. Batch ETL & Lakehouse Statistics

The PySpark batch ETL pipeline converted raw wide CSV files into canonical partitioned Parquet storage in `data/real_lake/clean_long/` in **57.8 seconds**.

Every single non-null cell from the raw files was accounted for and reconciled:

| Meter Stream | Raw Non-Null Readings | Clean Lake Rows | Discrepancy | Active Buildings | Physical Unit |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Electricity** | 2,553,072 | 2,553,072 | **0.0000** | 152 | kWh |
| **Chilled Water** | 1,207,550 | 1,207,550 | **0.0000** | 71 | Ton-hours / kBTU |
| **Steam** | 631,852 | 631,852 | **0.0000** | 40 | Pounds / kBTU |
| **Hot Water** | 579,955 | 579,955 | **0.0000** | 34 | kBTU |
| **Gas** | 343,836 | 343,836 | **0.0000** | 20 | Therms / MCF |
| **Water** | 189,712 | 189,712 | **0.0000** | 11 | Gallons / Liters |
| **Irrigation** | 136,941 | 136,941 | **0.0000** | 8 | Gallons |
| **Solar** | 51,492 | 51,492 | **0.0000** | 3 | kWh |
| **Total Fleet** | **5,694,410** | **5,694,410** | **0.0000** | **158** | — |

- **Physical Validity**: Zero negative values, zero missing timestamps, and zero invalid building IDs across all 5.69M rows.
- **Weather Processing**: Processed 331,166 weather records; derived relative humidity using the August-Roche-Magnus formula, yielding physically sound values bounded strictly between 2.13% and 100.0% (mean: 69.29%).

---

## 2. Spark Core RDD Primitive Results

Implemented in [`src/rdd_pipeline.py`](file:///d:/GridSense/src/rdd_pipeline.py) across 2.55 million clean electricity rows:
- **14 Distributed Primitives Demonstrated**: `textFile`, `filter`, `map`, `flatMap`, `reduceByKey`, `aggregateByKey`, `distinct`, `sortBy`, `takeOrdered`, `broadcast`, `join`, `reduce`, `accumulator`, `cache`, and DAG lineage inspection via `toDebugString`.
- **Fleet Electricity Total**: Computed via distributed RDD `reduce()`: **472,868,783.86 kWh** (matching DataFrame sums to the penny).
- **Zero-Reading Accumulator**: Distributed counter tracked exactly 2,823 zero-consumption hours across the fleet.

---

## 3. The 8 Spark SQL Business Intelligence Analyses

Executed in [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py) across all 5.69M rows and cross-verified against DuckDB:

1. **Query 1 (Top Consuming Buildings & Disparate Units)**:
   - Evaluated 10 largest single readings per meter type.
   - Identified that the 44.48-billion total in chilled water (led by `Eagle_education_Peter` with 44,476,410,000 units across 17,544 hours, averaging ~2.53M per hour) is **likely a unit or scaling issue in the source data, not verified**, and `Eagle_education_Peter` is excluded from chilled water comparisons.
   - Disparate meter types are strictly reported individually and never summed across types.
2. **Query 2 (Diurnal Demand Curve)**:
   - Mapped 24-hour fleet electricity load curve: baseload trough at 03:00 (153.30 kWh) rising during commercial business hours to peak at 14:00 (215.10 kWh).
3. **Query 3 (Weekend vs. Weekday Consumption)**:
   - Weekday electricity demand (192.05 kWh) is **slightly higher** than weekend demand (168.20 kWh), representing a +14.2% operational delta.
4. **Query 4 (Temperature Correlations)**:
   - Quantified Pearson correlation coefficients: Outdoor temperature against chilled water exhibits a **strong positive correlation** (mean $r = +0.6580$, median $r = +0.7107$, max $+0.9277$) driven by HVAC cooling. Temperature against electricity exhibits a **weak positive correlation** (mean $r = +0.1053$, median $r = +0.0836$) due to weather-insensitive baseloads (lighting, servers, appliances).
5. **Query 5 (Building Energy Use Intensity - EUI)**:
   - Top EUI building is `Robin_education_Audrea` (Education, 2,584.0 m²) with a two-year cumulative (2016 plus 2017) EUI of 1,947.52 kWh/m² and an annual EUI of 973.76 kWh/m²/yr.
   - Quality screening verified **0 buildings with floor area under 100 m²** (fleet minimum is 129.7 m²), and **exactly 0 buildings with annual EUI > 1,000 kWh/m²/yr**. High EUI values are described as unverified, possibly wrong floor area or specialized loads, rather than confirmed baselines.
6. **Query 6 (Monthly Seasonality)**:
   - Highlighted strong summer cooling peaks in July and August across electric and chilled water streams.
7. **Query 7 (Volatility Screening)**:
   - Screened buildings by coefficient of variation ($\sigma / \mu$), identifying highly erratic industrial loads vs. stable commercial baseloads.
8. **Query 8 (Data Quality Audit)**:
   - Quantified zero-reading counts across 5.69M rows (e.g., 2,823 zero readings in electricity, 0.11%).
- **Multi-Engine Parity**: Every per-meter query total was cross-verified between Spark SQL and DuckDB: **discrepancy was 0.0000 across all 8 meter streams**.

---

## 4. Anomaly Detection & The Seasonality Limitation

Implemented in [`src/anomaly_detector.py`](file:///d:/GridSense/src/anomaly_detector.py), scoring all 2017 observations against the 2016 hour-of-week profile (`baseline_how`).

### 2017 Data Reconciliation
Every clean reading in 2017 was tracked across all 8 meter streams:

$$\begin{aligned}
\text{Total Clean 2017 Readings} &= 2,695,828 \\
\text{No Baseline Row (Peacock secondary meters starting in 2017)} &= 17,167 \\
\text{Zero or Null Std (Inactive/flatlined slots in 2016)} &= 79,964 \\
\text{Evaluated Readings} &= 2,598,697 \\
\text{Verification Sum} &: 17,167 + 79,964 + 2,598,697 = \mathbf{2,695,828} \quad (\text{100\% Match})
\end{aligned}$$

### The Seasonality Limitation & Threshold Selection
The hour-of-week baseline averages 52 calendar weeks of 2016 into a single 168-hour weekly template, **completely ignoring seasonal temperature shifts**. As a result:
- At standard statistical thresholds ($|z| \ge 3.0$), the detector flags **284,942 alerts (10.965% alert rate)** because normal summer cooling loads appear as extreme outliers against an annual average.
- **Threshold Selection**: We selected **$|z| \ge 13.0$**, which flags **25,655 alerts (0.987%)**, satisfying the operational goal of flagging $\le 1\%$ of readings and isolating true physical equipment surges from seasonal weather drift.

### 2017 Reconciled Alert Counts & Rates by Meter Type ($|z| \ge 13.0$)
- **Electricity**: 11,879 alerts / 1,217,683 evaluated (**0.976%**)
- **Chilled Water**: 4,205 alerts / 573,804 evaluated (**0.733%**)
- **Gas**: 4,262 alerts / 160,741 evaluated (**2.651%**)
- **Water**: 1,957 alerts / 70,363 evaluated (**2.781%**)
- **Solar**: 3,038 alerts / 25,830 evaluated (**11.762%**)
- **Hot Water**: 244 alerts / 259,445 evaluated (**0.094%**)
- **Steam**: 70 alerts / 290,831 evaluated (**0.024%**)
- **Total Fleet**: **25,655 alerts / 2,598,697 evaluated (0.987%)**

---

## 5. Streaming Replay Benchmarks & Exact Reconciliation

High-throughput streaming replays were executed from Kafka through PySpark Structured Streaming to HBase and Parquet storage:

| Metric | 1-Week Benchmark (June 5–11, 2017) | 1-Month Benchmark (June 1–30, 2017) | Full-Year Benchmark (Full Year 2017) |
| :--- | :---: | :---: | :---: |
| **Target Period** | 7 calendar days | 30 calendar days | 365 calendar days |
| **Active Target Buildings** | 141 buildings | 143 buildings | 150 buildings |
| **Total Ingested Messages** | 23,698 events | 101,405 events | **1,218,383 events** |
| **Producer Elapsed Time** | 3.33 seconds | 12.89 seconds | **166.20 seconds** |
| **Producer Throughput** | **7,110.2 events/sec** | **7,865.7 events/sec** | **7,330.9 events/sec** |
| **Spark Streaming Settings** | `maxOffsetsPerTrigger: 15000` | `maxOffsetsPerTrigger: 15000` | `maxOffsetsPerTrigger: 30000` |
| **HBase Batching Settings** | Default batch | Default batch | `batch_size: 5000` |
| **Streaming Active Time** | ~23 seconds (5 batches) | ~59 seconds (7 batches) | **288.0 seconds (41 batches)** |
| **Streaming Throughput** | **~1,050 events/sec** | **1,718.7 events/sec** | **4,230.5 events/sec** |

### Integer Conservation Across Storage Sinks
In all three replays, the pipeline satisfied exact integer conservation:

$$\text{Total Ingested (1,218,383)} - \text{Dead-Letter (400)} - \text{Duplicates Dropped (200)} = \text{Cold Storage Valid (1,217,783)}$$

1. **Dead-Letter Storage (`data/cold/dead_letter`)**: Exactly **400 records** segregated (100 corrupt JSON, 100 negative, 100 null, 100 missing timestamps).
2. **Duplicate Suppression**: Exactly **200 duplicates** dropped by 2-hour watermarked deduplication (`dropDuplicates(["event_id"])`).
3. **Cold Storage Parquet (`data/cold/events`)**: Exactly **1,217,783 records** ($1,217,683$ clean lake readings + $100$ valid late events; 100% unique `event_id`s).
4. **HBase `meter_daily` Table**: Exactly **51,066 rows**, exactly matching the 51,066 distinct `(building_id, date)` combinations in 2017 clean electricity data across the 150 buildings.
5. **HBase `site_window_metrics` Table**: Exactly **128,217 rows** capturing rolling 6-hour sliding windows (1-hour slide).
6. **HBase `alerts` Table Parity & Boundary Event Explanation**:
   - The batch anomaly detector flagged **11,879** electricity alerts in 2017 ($|z| \ge 13.0$).
   - The real-time streaming pipeline stored **11,880 alerts** in HBase.
   - **Verification**: All 11,879 batch alerts are present in HBase ($100\%$ recall).
   - **Boundary Event**: Exactly one additional alert occurs: `('Lamb_education_Philomena', '2017-12-08 03:30:00')`:
     - Reading = $122.33$, Baseline $\mu = 29.3568$, Baseline $\sigma = 7.1518$.
     - Unrounded score: $z = (122.33 - 29.3568) / 7.1518 = 12.99997203...$
     - In `src/streaming_pipeline.py`, scores are stored rounded to 4 decimals before threshold filtering (`round(4)` $\to 13.0000$), triggering $13.0000 \ge 13.0$. In DuckDB batch SQL, the unrounded expression was evaluated prior to rounding ($12.999972 < 13.0$).
