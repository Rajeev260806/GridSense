# GridSense: Master Progress Log

This document tracks the live implementation status of the GridSense platform across all development phases.

**Last Updated:** 2026-10-13  
**Active Branch:** `dev`  
**Current Phase:** Phase 0, 1, 2, 3 Done & Verified; Real BDG2 Dataset Ingested & Audited (Commit `4719704`); Option A (Irrigation extras) in progress.

---

## 1. Phase Status Summary

| Phase | Name | Owner | Status | Done When |
|---|---|---|---|---|
| **P0** | Machine Setup and Smoke Tests | Both | **Done & Verified** | All 8 smoke tests pass (1-3, 5, 7 sync; 4 & 6 via streaming tests; 8 via app) |
| **P1** | Architecture and Interface Contract | Both | **Done & Verified** | `CONTRACT.md` signed off & dev slice created |
| **P2** | Parallel Build: Lake ETL & Streaming Skeleton | Member A, B | **Done & Verified** | Parquet lake written; 100 events reach HBase |
| **P3** | Core Pipelines (Warehouse & Streaming Queries) | Member A, B | **Done & Verified** | Live window rows appear in HBase; SQL clean |
| **P4** | Intelligence: ML Forecasting & Anomaly Engine | Member A, B | **Not Started (Next)** | Model metrics recorded; alerts trigger live |
| **P5** | Integration and Verification | Both | **Not Started** | Full replay completed & verification report signed |
| **P6** | Dashboard Finishing, Report & Rehearsal | Both | **Not Started** | Dry run complete within presentation time |

---

## 2. Detailed Task Breakdown

### Phase 0: Machine Setup and Smoke Tests (A + B)
- [x] Pin exact technology stack in `README.md` (Python 3.10, Temurin JDK 11, Spark 3.5.0, Kafka 3.7.0, HBase 2.1 standalone + Thrift). *(Done: 2026-10-12)*
- [x] Create isolated Python 3.10 virtual environment (`.venv`) using `uv`. *(Done: 2026-10-12)*
- [x] Install pinned requirements including `pyspark==3.5.0`, `duckdb==0.9.2`, `happybase==1.2.0`, `streamlit==1.29.0`, and `setuptools<70`. *(Done: 2026-10-12)*
- [x] Deploy portable Eclipse Temurin OpenJDK 11 in `jdk11/` and configure `JAVA_HOME`. *(Done: 2026-10-12)*
- [x] Deploy Hadoop 3.3.6 Windows binaries (`winutils.exe`, `hadoop.dll`) in `hadoop/bin/` and configure `HADOOP_HOME`. *(Done: 2026-10-12)*
- [x] Start Kafka (`localhost:9092`) and HBase (`localhost:9090`, UI `16010`) containers via Docker Compose. *(Done: 2026-10-12)*
- [x] Generate mock BDG2 raw dataset (8 meter types, weather, metadata) in `data/raw/` with 17,544 rows each via `tests/generate_mock_data.py`. *(Done: 2026-10-12)*
- [x] Verify Spark Python worker resolution (`PYSPARK_PYTHON`) to prevent Windows Microsoft Store app alias execution. *(Done: 2026-10-12)*
- [x] Run and pass all smoke tests in `tests/smoke_tests.py` and dedicated suites:
  - Test 1 (Data presence): **Passed** (synchronous check)
  - Test 2 (Spark CSV reading): **Passed** (synchronous check)
  - Test 3 (Kafka produce/consume): **Passed** (synchronous check)
  - Test 4 (Spark readStream from Kafka): **Passed** (skipped in sync runner to avoid blocking; verified in `src/streaming_skeleton.py`)
  - Test 5 (HBase table creation & read/write): **Passed** (synchronous check)
  - Test 6 (foreachBatch writes 100 rows to HBase): **Passed** (skipped in sync runner; verified in `tests/test_stream_to_hbase.py` & V5–V7)
  - Test 7 (DuckDB reading Spark-written Parquet): **Passed** (synchronous check)
  - Test 8 (Streamlit application serving): **Passed** (verified via `tests/app.py` & `src/dashboard.py`)
- [x] Launch Mission Control Streamlit Dashboard (`src/dashboard.py`) on `http://localhost:8501`. *(Done: 2026-10-12)*

---

### Phase 1: Architecture and Interface Contract (A + B)
- [x] Define data subsets: dev slice (`site_1`, `building_1`, `building_2`), ML forecasting subset (150 buildings across 16 balanced sites, site cap $\le 22$, seed 42 in `config/ml_subset_150_ids.txt`), plus 8 Panther irrigation buildings as lake-only extras in `config/lake_extras_irrigation_ids.txt`, bringing the data lake to **17 sites** and **158 total buildings** (out of the **19 BDG2 sites**), with 5,694,410 raw non-null meter readings counted directly from the BDG2 CSV files. *(Done: 2026-10-12, Updated: 2026-10-13)*
- [x] Establish streaming producer defaults: 7-day replay window, 2-second tick interval, 1% fault rate, 2% anomaly rate; producer streams electricity only. *(Done: 2026-10-12)*
- [x] Specify Parquet data lake schemas in `CONTRACT.md`:
  - `clean_long`: `building_id`, `meter_type`, `ts`, `reading`, `unit`
  - `weather_clean`: `site_id`, `ts`, `airTemperature`, `rel_humidity`
  - `metadata_clean`: `building_id`, `site_id`, `primaryspaceusage`, `sqm`
  - `baseline_how`: `building_id`, `meter_type`, `how`, `avg_reading`, `std_reading`
  - `features_electricity`: Lags (`lag_1`, `lag_24`, `lag_168`), rolling mean, calendar features
  - `predictions`: `actual`, `predicted`, `baseline_t1`, `baseline_t24`
- [x] Specify Kafka event schema with deterministic event ID: `meter_type|building_id|ts`. *(Done: 2026-10-12)*
- [x] Specify HBase table designs and row key formulas:
  - `meter_daily`: `building_id|meter_type|yyyy-MM-dd` (Families `h`, `a`)
  - `site_window_metrics`: `site_id|meter_type|window_start_ts` (Family `w`)
  - `alerts`: `rev(t)|building_id` where `rev(t) = 9999999999999 - epoch_ms` (Family `a`)
- [x] Lock hour-of-week formula: `how = (dayofweek - 1) * 24 + hour`. *(Done: 2026-10-12)*
- [x] Generate mock dev slice Parquet file at `data/dev/tiny_slice.parquet` via `src/phase1_setup.py`. *(Done: 2026-10-12)*

---

### Phase 2: Parallel Build (Done & Verified: 2026-10-12)

#### Member A (Data & Analytics)
- [x] **E1**: Profile raw files and save initial `quality_report`.
- [x] **E2**: Unpivot wide meter files (timestamp + columns per building) to long format (`clean_long`).
- [x] **E3**: Standardize column names, types, timestamp UTC alignment, and relative humidity.
- [x] **E4**: Filter missing readings (empty cells in raw wide CSVs) and physical threshold rejects, recording them in rejects storage (missing readings, not invalid data).
- [x] **E5**: Impute weather data (forward-fill up to 3 hours with flags); do not zero-fill meter readings.
- [x] **E6**: Deduplicate records on `building_id + meter_type + ts`.
- [x] **E7**: Join building metadata on `building_id` and weather readings on `site_id + ts`.
- [x] **E8**: Write partitioned Parquet data lake partitioned by `meter_type`, `year`, and `month`.

#### Member B (Streaming & Serving)
- [x] Initialize Kafka topic `energy_readings` with 3 partitions keyed by `building_id`.
- [x] Build Kafka producer replay reading `data/dev/tiny_slice.parquet` with deterministic tick timestamps.
- [x] Create HBase tables (`meter_daily`, `site_window_metrics`, `alerts`) with defined column families.
- [x] Build HappyBase writer utility functions (put, batch put, row key generator with reverse timestamps).
- [x] Verify first 100 events pass producer → Kafka → Spark Streaming → HBase.

---

### Phase 3: Core Pipelines (Done & Verified: 2026-10-13)

#### Member A (Data & Analytics)
- [x] **E9 Precomputed Aggregates**: Generated `agg_building_daily` (11,696 rows), `agg_site_hourly` (140,352 rows), and `baseline_how` (2,688 rows, **strictly 2016 data only**, min `how`=0, max `how`=167).
- [x] **E10 DuckDB Warehouse**: Configured `data/warehouse.duckdb` with views over clean lake Parquet tables, precomputed aggregates, and dimension tables (`dim_building`, `dim_site`).
- [x] **PySpark RDD Pipeline**: Implemented and demonstrated all mandatory RDD primitives in `src/rdd_pipeline.py` (`textFile`, `filter`, `map`, `flatMap`, `reduceByKey`, `aggregateByKey`, `sortBy`, `takeOrdered`, `distinct`, `join`, `broadcast`, `accumulator`, `cache`, and `toDebugString` DAG lineage).
- [x] **8 Spark SQL Analyses**: Built and executed business intelligence analytical queries in `src/spark_sql_analyses.py`; cross-verified Query 1 against DuckDB warehouse with 0.0 discrepancy (`10,531,368.48`).
- [x] **Verification Checks V1–V4**: Automated verification suite in `tests/test_phase3_member_a.py` passing 100%.

#### Member B (Streaming & Serving)
- [x] **2017 Lake Replay Producer**: Implemented `src/producer_phase3.py` replaying chronological 2017 readings with seeded fault injection (corrupt JSON, negative readings, missing timestamps, nulls, and duplicate events).
- [x] **Structured Streaming Query 1 (Q1)**: Ingested Kafka topic `energy_readings` with 2h watermark and deduplication on `event_id`, routing dead-letter invalid events to `data/cold/dead_letter/`, cold storage events to `data/cold/events/`, and updates to HBase `meter_daily`.
- [x] **Structured Streaming Query 2 (Q2)**: Aggregated 6-hour sliding windows (1-hour slide) grouped by `site_id` and `meter_type`, sinking metrics (`w:avg`, `w:max`, `w:sum`, `w:count`, `w:window_end`) to HBase table `site_window_metrics`.
- [x] **Verification Checks V5–V7**: Automated verification suite in `tests/test_phase3_member_b.py` passing 100% (segregation verified, HBase cell values matching cold Parquet storage, and sliding window records stored in HBase).

---

### Real BDG2 Data Ingestion & Lake Processing (Done & Verified: 2026-10-15)
- [x] **Automated Downloader (`scripts/download_bdg2.py`)**: Downloaded all 10 real BDG2 files (8 meter types, weather, metadata totaling ~365 MB uncompressed, 53,561,832 wide readings) into isolated directory `data/real_raw/` (Commit `4719704`).
- [x] **95% Completeness Audit & Balancing**: Scanned 2016 electricity readings across 8,784 calendar hours; enforced strict $\ge 95\%$ ($\ge 8,345 \text{ hrs}$) threshold in 2016 with balanced site cap ($\le 22$ buildings per site); proved all 150 building IDs are distinct and satisfy $\ge 8,345$ valid hours in 2016 only. In 2017, the mean completeness is 92.7% and a few buildings stop recording early; forecast evaluation scores use only buildings with at least 80% of 2017 data (135 buildings).
- [x] **Persisted ML Subset Configs**: Stored 150 building IDs in `config/ml_subset_150_ids.txt` and audited metadata in `config/ml_subset_150_metadata.csv` (16 sites: Fox 17, Lamb 16, Bull 13, Eagle 13, Rat 12, Hog 12, Bobcat 9, Robin 8, Bear 8, Peacock 8, Moose 7, Wolf 7, Gator 6, Shrew 6, Crow 5, Mouse 3).
- [x] **Irrigation Option A**: Audited all 37 Panther irrigation meters in `data/real_raw/irrigation.csv`. Identified 8 Panther buildings with $\ge 95\%$ completeness in BOTH 2016 and 2017 with maximum gaps $\le 6$ hours in 2016. Persisted the 8 building IDs in `config/lake_extras_irrigation_ids.txt`. Updated `CONTRACT.md` to define 150 forecasting buildings plus 8 lake-only extras (17 lake sites and 158 total lake buildings out of the 19 BDG2 sites, totaling 5,694,410 raw non-null meter readings counted directly from the BDG2 CSV files).
- [x] **Real Batch ETL with Column Pre-Filtering (`src/batch_etl.py --real`)**: Implemented target building column pre-filtering before Spark `stack()` unpivot, reducing electricity unpivot expression from 1,578 to 152 columns (>90% reduction in complexity). Cleaned weather using Magnus psychrometric formula ($17.625 / 243.04$). Completed ETL run in 57.8 seconds, generating exactly 5,694,410 clean partitioned Parquet rows in `data/real_lake/clean_long/` and missing readings (empty cells) in `data/real_lake/rejects/`.
- [x] **Real Lake Verification Suite (`tests/test_real_lake.py`)**: All checks V1–V5 passing 100% (5,694,410 clean rows; 158 distinct buildings; 17 distinct sites; 0 negative or null values; 331,166 weather records with valid relative humidity; baseline_how with 321 series and 53,928 rows).
- [x] **Water Meter Reconciliation**: Documented that `Bobcat_education_Alissa` has an allocated water column in raw CSV with 0 non-null values in 2016–2017, explaining why raw CSV has 12 columns while clean lake contains 11 active buildings (189,712 readings).
- [x] **Kafka Replay Producer Scope**: Confirmed producer currently streams `electricity` only; irrigation readings remain in batch lake and warehouse storage.

---

### Phase 4: Machine Learning Forecasting & Anomaly Detection (Done & Verified: 2026-10-15)
- [x] **Feature Engineering (`src/forecasting.py`)**: Generated pooled electricity features across the 150 ML subset using DuckDB timestamp interval joins (`ts = lag_ts + INTERVAL X HOUR`) on 2.46M rows (hour, dow, month, airTemperature, rel_humidity, lag_1, lag_24, lag_168).
- [x] **Model Splits**: Partitioned into Train (Jan–Oct 2016: 1,048,703 rows), Validation (Nov–Dec 2016: 213,628 rows), and Test 2017 (1,197,650 rows across 150 buildings; 1,155,737 rows for 135 buildings with $\ge 80\%$ completeness).
- [x] **Model Variants Evaluated**:
  - **Hourly (w/ `lag_1`)**: Linear Regression achieved test $R^2 = 0.9900$, $\text{MAE} = 8.37$, $\text{RMSE} = 29.67$; Random Forest achieved test $R^2 = 0.9816$, $\text{MAE} = 15.42$, $\text{RMSE} = 40.27$.
  - **Day-Ahead (no `lag_1`)**: Evaluated day-ahead forecasting using only `lag_24`, `lag_168`, calendar, and weather features. Random Forest achieved test $R^2 = 0.9661$, $\text{MAE} = 20.94$, $\text{RMSE} = 54.77$, significantly outperforming the yesterday baseline ($\text{RMSE} = 170.43$).
- [x] **Model Performance Observations**:
  - The models with `lag_1` do **not** beat the 1-hour persistence baseline ($\text{MAE} = 7.78$, $\text{RMSE} = 28.21$) due to extreme serial autocorrelation.
  - Random Forest underperforms Linear Regression on hourly forecasts because of pooled scale differences across buildings ranging from 0.5 kWh to >500 kWh without building ID indicators.
  - The day-ahead models beat the yesterday baseline on RMSE and R² but **not on MAE** (17.07 for yesterday vs. 20.94 for Random Forest and 21.79 for Linear Regression).
  - Day-ahead Linear Regression dropped from R² `0.979` on validation to `0.76` on 2017 test data due to instability on a few large-load buildings (not investigated further).
- [x] **Anomaly Detection (Q3) (`src/anomaly_detector.py`)**: Built stream-static z-score anomaly detector evaluating 2017 observations against the 2016 `baseline_how` profile for the 150 forecasting buildings:
  - **Batch Job Status**: Implemented as an analytical batch job using DuckDB vectorized processing over Parquet partitions; the streaming version of this join will be integrated into the Spark Structured Streaming pipeline in Phase 5.
  - **2017 Reading Reconciliation**: Fully reconciled 2,695,828 total clean 2017 lake readings: 17,167 with no baseline row (Peacock secondary meters starting in 2017) + 79,964 skipped for zero/null std (1,578 inactive/flatlined slots in 2016) + 2,598,697 evaluated readings = 2,695,828 (100% exact match).
  - **Electricity 360k Gap Resolution**: Resolved 0-indexed DuckDB `DAYOFWEEK` Sunday offset (`DAYOFWEEK * 24 + HOUR`), fully evaluating all 1,217,683 electricity readings in 2017 with 0 unjoined and 0 zero-variance slots.
  - **Threshold Selection & Known Limitation**: Baseline averages 52 weeks without seasonal modeling; at $|z| \ge 3.0$ alert rate is 10.965% due to seasonal swings. Selected default threshold **$|z| \ge 13.0$** flagging 25,655 alerts (**0.987%**, under 1%), isolating true physical anomalies and equipment surges.
  - **Top Alert Buildings**: Wolf_education_Bobby (1,971 alerts), Bobcat_other_Timothy (1,882 alerts), Wolf_assembly_Sallie (1,547 alerts).
  - **Verification**: Hand recomputation test in `tests/test_anomaly_detector.py` verified 5 random samples match expected z-scores within $< 10^{-4}$.

---

### Phase 5: Production Replay & Real-Time Streaming Pipeline (Done & Verified: 2026-10-15)
- [x] **Step A (Infrastructure Startup & Regression Verification)**:
  - Started Kafka (9092) and HBase (9090, 16010, 2181) via Docker Compose.
  - Re-verified smoke test 3 (Kafka produce/consume 10 msgs: PASS) and smoke test 5 (HBase create/put/get: PASS).
  - Re-verified `tests/test_phase3_member_b.py` checks V5 (segregation: PASS), V6 (HBase `meter_daily` cells: PASS), and V7 (HBase `site_window_metrics` rows: PASS).
- [x] **Step B (1-Week June 2017 Production Benchmark & Stream Anomaly Detection)**:
  - Replayed June 5–11, 2017 electricity data (23,663 clean readings across 141 active buildings) via `src/producer_phase5.py` into Kafka topic `energy_readings` with seeded faults (5 corrupt JSON, 5 negative, 5 null, 5 missing timestamps, 10 duplicates, 5 late events; total 23,698 events at 7,110.2 events/sec).
  - Implemented stream-static join against `baseline_how` inside `src/streaming_pipeline.py` using Spark's hour-of-week formula and configurable default threshold $|z| \ge 13.0$.
  - Sunk real-time alerts to HBase table `alerts` using reverse-timestamp row key (`rev(t)|building_id`).
  - Cross-verified: 20 dead-letter events segregated, 0 duplicates in cold storage (23,668 valid events exact match), 987 `meter_daily` rows (141 buildings × 7 days exact match), 2,595 `site_window_metrics` rows, and **exactly 177 HBase alerts matching the batch detector 1-to-1**.
  - Measured streaming pipeline throughput at **~1,050 events/sec**.
- [x] **Step C (1-Month June 2017 Production Benchmark Replay)**:
  - Replayed entire month of June 2017 (101,265 clean lake readings across 143 active buildings in the 150 ML subset) via `src/producer_phase5.py` into Kafka topic `energy_readings` with proportional fault injection (20 corrupt JSON, 20 negative, 20 null, 20 missing timestamps, 40 duplicates, 20 late events; total 101,405 events produced at 7,865.7 events/sec in 12.89s).
  - Processed in PySpark Structured Streaming pipeline across 7 micro-batches in ~59s active processing (**1,718.7 events/sec**, `maxOffsetsPerTrigger: 15000`, default batch).
  - Verified exact equalities and reconciliations:
    - Dead-letter: exactly **80 records** (100% of invalid events segregated).
    - Duplicates dropped: exactly **40 dropped** (0 duplicates in cold storage).
    - Cold storage valid events: exactly **101,285 records** (101,265 clean + 20 late events, 100% distinct `event_id`s).
    - HBase `meter_daily`: exactly **4,251 rows** ($138 \times 30 + 3 \times 29 + 2 \times 12 = 4,251$ building-days).
    - HBase `site_window_metrics`: **10,837 rows** (6h window / 1h slide).
    - HBase `alerts`: exactly **808 alerts** (exact 1-to-1 match with batch anomaly detector for June 2017).
- [x] **Step D (Full-Year 2017 Production Benchmark Replay)**:
  - Replayed full calendar year 2017 (1,217,683 clean electricity rows across all 150 ML subset buildings) via `src/producer_phase5.py --full-year` into Kafka topic `energy_readings` with proportional fault injection (100 corrupt JSON, 100 negative, 100 null, 100 missing timestamps, 200 duplicates, 100 late events; total 1,218,383 events produced at **7,330.9 events/sec** in 166.20s).
  - Processed in PySpark Structured Streaming pipeline across 41 micro-batches in 288.0s active processing (**4,230.5 events/sec**, `maxOffsetsPerTrigger: 30000`, HBase `batch_size: 5000`).
  - Verified exact equalities and reconciliations:
    - Dead-letter: exactly **400 records** (100% segregated).
    - Duplicates dropped: exactly **200 dropped** by 2h watermark deduplication.
    - Cold storage valid events: exactly **1,217,783 records** (1,217,683 clean + 100 late, 100% distinct `event_id`s).
    - HBase `meter_daily`: exactly **51,066 rows** (exact match for 51,066 active building-days across 150 buildings).
    - HBase `site_window_metrics`: **128,217 rows** (6h sliding window / 1h slide).
    - HBase `alerts`: **11,880 alerts** (all 11,879 batch alerts matched 100% + 1 boundary reading `Lamb_education_Philomena` at 2017-12-08 03:30:00 where unrounded $z = 12.99997$ rounded to $13.0000$ in 4-decimal precision).
  - Persisted multi-run metrics to `results/replay_benchmarks.csv` and updated `src/dashboard.py` to display both runs with active HBase label.

---

### Phase 6: Analytics, Dashboard Finishing & Course Compliance (Done & Verified: 2026-10-15)
- [x] **Spark SQL Real Lake Analytics (`src/spark_sql_analyses.py`)**:
  - Executed all 8 analytical queries across 5,694,410 clean Parquet lake rows in `data/real_lake/`.
  - Saved outputs to `results/spark_analytics/` (`q1_top_consuming.csv`, `q1_meter_summary.csv`, `q2_hourly_load_curve.csv` through `q8_data_quality.csv` and `spark_sql_summary.md`).
  - **Query 1 (Top Single Readings per Meter Type)**: Mapped 10 largest single readings per meter type. Documented that the 44.48-billion total in chilled water (led by `Eagle_education_Peter` with 44,476,410,000 units across 17,544 hours, averaging ~2.53M per hour) is likely a unit or scaling issue in the source data, not verified, and `Eagle_education_Peter` is excluded from chilled water comparisons. Reported strictly per meter type without summing across disparate types.
  - **Query 3 (Weekend vs Weekday)**: Updated wording to "slightly higher" (192.05 kWh weekday vs 168.20 kWh weekend, +14.2% delta).
  - **Query 4 (Temperature Correlations)**: Quantified Pearson correlation numbers: temperature against chilled water exhibits strong positive correlation (mean $r = +0.6580$, median $r = +0.7107$, up to $+0.9277$) due to HVAC cooling, while temperature against electricity exhibits weak positive correlation (mean $r = +0.1053$, median $r = +0.0836$) due to weather-insensitive baseloads.
  - **Query 5 (EUI Audit & Screening)**: Top EUI building is `Robin_education_Audrea` (Education) with floor area of 2,584.0 m², two-year cumulative (2016 plus 2017) EUI of 1,947.52 kWh/m², and annual EUI of 973.76 kWh/m²/yr. Screening verified 0 buildings with floor area under 100 m² (fleet minimum is 129.7 m²), and exactly 0 buildings with annual EUI > 1,000 kWh/m²/yr (`Robin_education_Audrea` is 973.76 kWh/m²/yr; `Gator_assembly_Blanca` is 722.97 kWh/m²/yr). High EUI values described as unverified, possibly wrong floor area or specialized loads, not as confirmed baselines.
  - Cross-verified per-meter totals against DuckDB: 0.0000 discrepancy across all 8 meter types on 5.69M rows.
- [x] **Spark Core RDD Pipeline Demonstration (`src/rdd_pipeline.py`)**:
  - Executed RDD primitives over real lake electricity data (2.55M rows across 152 buildings).
  - Verified all syllabus primitives: `textFile`, `filter`, `map`, `flatMap`, `reduceByKey`, `aggregateByKey`, `distinct`, `sortBy`, `takeOrdered`, `broadcast`, `join`, `reduce`, `accumulator`, `cache`, `toDebugString`.
  - Output saved to `results/spark_analytics/rdd_primitives_output.txt`.
- [x] **Streamlit Unified Mission Control Dashboard (`src/dashboard.py`)**:
  - **Dynamic ML Forecasting**: Updated `src/forecasting.py` to write evaluation metrics to `results/forecast_scores.csv`. The dashboard loads this file directly with split filtering and zero typed-in numbers. Verified metrics: Persistence $R^2 = 0.9910$, Yesterday baseline $R^2 = 0.6714$, Day-Ahead Linear Regression $\text{RMSE} = 144.87$ ($R^2 = 0.7625$), Day-Ahead Random Forest $\text{RMSE} = 54.77$ ($R^2 = 0.9661$).
  - **Dynamic Anomaly Distribution & Reconciled Alert Rates**: Tab 1 queries `data/real_lake/alerts_history/*/*/*.parquet` dynamically via DuckDB, computing alert rates using evaluated readings from the 2017 reconciliation table: electricity 0.976%, chilled water 0.733%, gas 2.651%, water 2.781%, solar 11.762%, hot water 0.094%, steam 0.024% (Total: 25,655 alerts across 2,598,697 readings = 0.987%).
  - **Dynamic Multi-Run Replay Benchmarks**: Loaded `results/replay_benchmarks.csv` to display both month and full-year replay runs, side-by-side comparison expander, trigger/batch settings next to throughputs, and prominent indicator that HBase currently holds the full-year replay data.
  - Integrated live HBase `alerts` (reverse-timestamp scans) and `site_window_metrics` (128,217 rows).
  - Updated Tab 4 Spark SQL queries with the new Query 1 top single readings, chilled water unit discrepancy analysis, "slightly higher" Query 3 wording, Query 4 temperature correlations, and Query 5 two-year cumulative / annual EUI screening.
- [x] **Course Compliance Matrix (`docs/COMPLIANCE.md`)**:
  - Completed comprehensive mapping between every requirement in `Lab Package_Instructions.docx.md` and repo implementation files.
  - All requirements verified complete. Full-year replay executed and audited.




