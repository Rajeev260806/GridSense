# 03: The Project Phases — From Zero to Production

> **In short:**  
> 1. GridSense was engineered across seven structured phases (Phases 0 through 6), moving from environment setup to real big data lakehouse analytics and full-year streaming.  
> 2. Every single phase ended with automated verification tests that proved mathematical correctness before moving forward.  
> 3. This guide outlines the goals, files built, verification tests, and key results for each phase.

---

## Phase 0: Environment Setup & Infrastructure Verification

- **Goal**: Set up a clean, self-contained development environment on Windows without polluting the host operating system or requiring administrator privileges, and verify all external components.
- **What Was Built**:
  - Downloaded portable OpenJDK 11 (`jdk11/`) and Hadoop 3.3.6 winutils (`hadoop/bin/`).
  - Created isolated Python 3.10 virtual environment (`.venv`) managed via `uv`.
  - Configured [`docker-compose.yml`](file:///d:/GridSense/docker-compose.yml) with Kafka 3.7.0 (KRaft mode, port 9092) and HBase 2.1 Standalone (ports 9090 Thrift, 16010 UI, 2181 ZK).
  - Authored automated P0 smoke test runner.
- **Key Files**:
  - [`docker-compose.yml`](file:///d:/GridSense/docker-compose.yml)
  - [`requirements.txt`](file:///d:/GridSense/requirements.txt)
  - [`tests/smoke_tests.py`](file:///d:/GridSense/tests/smoke_tests.py)
  - [`docs/phases/phase-0-setup.md`](file:///d:/GridSense/docs/phases/phase-0-setup.md)
- **What Was Verified**:
  - `tests/smoke_tests.py` ran 7 tests: verified JDK/Hadoop environment discovery, Kafka message production and consumption, HBase connection and put/get roundtrip, and DuckDB querying Spark Parquet.
- **Key Results**: All P0 smoke tests passed, establishing a rock-solid infrastructure foundation.

---

## Phase 1: Contract, Profiling & Synthetic Mock Lake

- **Goal**: Formulate strict architectural contracts, define data schemas, row key formats, and establish an ultra-fast local mock data generator to enable rapid development cycles.
- **What Was Built**:
  - Authored the authoritative [`CONTRACT.md`](file:///d:/GridSense/CONTRACT.md) specifying field names, data types, physical units, and HBase row key formatting rules.
  - Created synthetic data generators simulating 17,544 hourly timestamps (2 full years) across 2 buildings.
- **Key Files**:
  - [`CONTRACT.md`](file:///d:/GridSense/CONTRACT.md)
  - [`tests/generate_mock_data.py`](file:///d:/GridSense/tests/generate_mock_data.py)
  - [`src/phase1_setup.py`](file:///d:/GridSense/src/phase1_setup.py)
  - [`docs/phases/phase-1-contract.md`](file:///d:/GridSense/docs/phases/phase-1-contract.md)
- **What Was Verified**:
  - Schema consistency and unpivot correctness on simulated multi-meter data.
- **Key Results**: Strict data contracts locked before touching real data, avoiding architectural rework.

---

## Phase 2: Real BDG2 Data Ingestion & Audited Selection

- **Goal**: Download the authentic Building Data Genome 2 dataset (~365 MB), audit building data completeness, select the 150 ML forecasting buildings, audit Panther irrigation meters (Option A), and execute the real PySpark batch ETL pipeline.
- **What Was Built**:
  - Automated downloader fetching all 10 raw BDG2 CSV files into `data/real_raw/`.
  - Audited 2016 electricity data for $\ge 95\%$ completeness ($\ge 8,345/8,784\text{ hrs}$) with a site cap $\le 22$, selecting the 150 core forecasting buildings.
  - Audited Panther irrigation meters under Option A, adding 8 buildings with $\ge 95\%$ completeness in both 2016 and 2017 as lake-only extras.
  - Engineered PySpark batch ETL with **target building column pre-filtering** (reducing stack columns from 1,578 to 152) and psychrometric relative humidity calculation using the **August-Roche-Magnus** formula.
  - Precomputed 2016 baseline hour-of-week profile (`baseline_how`, 53,928 rows).
- **Key Files**:
  - [`scripts/download_bdg2.py`](file:///d:/GridSense/scripts/download_bdg2.py)
  - [`config/ml_subset_150_ids.txt`](file:///d:/GridSense/config/ml_subset_150_ids.txt)
  - [`config/ml_subset_150_metadata.csv`](file:///d:/GridSense/config/ml_subset_150_metadata.csv)
  - [`config/lake_extras_irrigation_ids.txt`](file:///d:/GridSense/config/lake_extras_irrigation_ids.txt)
  - [`src/batch_etl.py`](file:///d:/GridSense/src/batch_etl.py)
  - [`tests/test_real_lake.py`](file:///d:/GridSense/tests/test_real_lake.py)
- **What Was Verified**:
  - [`tests/test_real_lake.py`](file:///d:/GridSense/tests/test_real_lake.py) passed checks V1–V5: exactly 5,694,410 clean lake rows; 158 distinct buildings; 17 sites; 0 negative or null readings; 331,166 valid weather records; 321 active 2016 baseline series (53,928 rows).
- **Key Results**: Real data lake fully populated in 57.8 seconds with $0.0000$ raw-to-lake row discrepancy.

---

## Phase 3: Core Pipelines (Analytics & Initial Streaming)

- **Goal**: Implement both halves of the platform: Member A built precomputed aggregates, DuckDB analytical warehouse views, Spark Core RDD transformations, and 8 Spark SQL queries; Member B built the Kafka replay producer, PySpark Structured Streaming with watermarked deduplication, and HBase sinks.
- **What Was Built**:
  - Precomputed aggregate jobs generating daily building rollups and hourly site summaries.
  - Zero-copy DuckDB analytical warehouse in [`src/duckdb_warehouse.py`](file:///d:/GridSense/src/duckdb_warehouse.py).
  - Spark Core RDD primitive demonstration pipeline in [`src/rdd_pipeline.py`](file:///d:/GridSense/src/rdd_pipeline.py).
  - 8 Spark SQL analytical queries in [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py).
  - 2017 Kafka replay producer with injected faults (corrupt JSON, negative readings, nulls, missing timestamps, duplicates, late events).
  - PySpark Structured Streaming pipeline sinking valid records to Parquet cold storage, invalid records to dead-letter storage, daily updates to HBase `meter_daily`, and 6-hour sliding windows to HBase `site_window_metrics`.
- **Key Files**:
  - [`src/aggregates.py`](file:///d:/GridSense/src/aggregates.py)
  - [`src/duckdb_warehouse.py`](file:///d:/GridSense/src/duckdb_warehouse.py)
  - [`src/rdd_pipeline.py`](file:///d:/GridSense/src/rdd_pipeline.py)
  - [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py)
  - [`src/producer_phase3.py`](file:///d:/GridSense/src/producer_phase3.py)
  - [`src/streaming_pipeline.py`](file:///d:/GridSense/src/streaming_pipeline.py)
  - [`tests/test_phase3_member_a.py`](file:///d:/GridSense/tests/test_phase3_member_a.py)
  - [`tests/test_phase3_member_b.py`](file:///d:/GridSense/tests/test_phase3_member_b.py)
- **What Was Verified**:
  - `tests/test_phase3_member_a.py`: Checks V1–V4 passed (all meter totals match, 0.0 discrepancy).
  - `tests/test_phase3_member_b.py`: Checks V5–V7 passed (dead-letter segregation, HBase cell updates matching cold storage, sliding window row creation).
- **Key Results**: Complete end-to-end integration verified on both batch and streaming paths.

---

## Phase 4: Machine Learning Forecasting & Anomaly Detection

- **Goal**: Train and evaluate energy demand forecasting models for 1-hour ahead and 24-hour ahead horizons, and construct an analytical z-score anomaly detector.
- **What Was Built**:
  - Feature engineering pipeline using DuckDB interval joins on 2.46M rows (`hour`, `dayofweek`, `month`, `airTemperature`, `rel_humidity`, `lag_1`, `lag_24`, `lag_168`).
  - Trained PySpark ML `LinearRegression` and `RandomForestRegressor` models on 2016 data and evaluated against 2017 test data (all 150 buildings and 135 buildings $\ge 80\%$).
  - Analytical z-score anomaly detector evaluating all 2017 readings against the 2016 `baseline_how` profile, with sensitivity analysis across thresholds $|z| \in [3, 13]$.
  - Persisted verified scores to [`results/forecast_scores.csv`](file:///d:/GridSense/results/forecast_scores.csv).
- **Key Files**:
  - [`src/forecasting.py`](file:///d:/GridSense/src/forecasting.py)
  - [`src/anomaly_detector.py`](file:///d:/GridSense/src/anomaly_detector.py)
  - [`tests/test_anomaly_detector.py`](file:///d:/GridSense/tests/test_anomaly_detector.py)
  - [`results/forecast_scores.csv`](file:///d:/GridSense/results/forecast_scores.csv)
- **What Was Verified**:
  - [`tests/test_anomaly_detector.py`](file:///d:/GridSense/tests/test_anomaly_detector.py) passed: hand-recomputed z-scores for 5 random readings matched detector outputs within $< 10^{-4}$ tolerance.
- **Key Results**: Identified that 1-hour persistence beats ML models due to extreme serial autocorrelation ($R^2 = 0.9910$ vs LR $0.9900$ and RF $0.9816$). On day-ahead forecasts, Random Forest achieved $R^2 = 0.9661$ and cut RMSE by 68%. Selected default anomaly threshold $|z| \ge 13.0$, flagging 25,655 alerts (0.987%).

---

## Phase 5: Production Streaming Replay Benchmarks

- **Goal**: Replay production data from Kafka through the PySpark Structured Streaming pipeline into HBase and Parquet storage, incorporating real-time stream-static anomaly detection and proving exact integer storage reconciliation.
- **What Was Built**:
  - Enhanced [`src/producer_phase5.py`](file:///d:/GridSense/src/producer_phase5.py) supporting arbitrary date intervals and `--full-year` execution with proportional fault injection.
  - Implemented real-time stream-static join against `baseline_how` in [`src/streaming_pipeline.py`](file:///d:/GridSense/src/streaming_pipeline.py), writing alerts to HBase table `alerts` with reverse-timestamp row keys (`rev(t)|building_id`).
  - Optimized HappyBase Thrift batching (`batch_size=5000`) and Spark trigger settings (`maxOffsetsPerTrigger=30000`).
  - Executed 1-week (June 5–11), 1-month (June 1–30), and full-year (2017) streaming benchmarks.
  - Persisted throughputs and settings to [`results/replay_benchmarks.csv`](file:///d:/GridSense/results/replay_benchmarks.csv).
- **Key Files**:
  - [`src/producer_phase5.py`](file:///d:/GridSense/src/producer_phase5.py)
  - [`src/streaming_pipeline.py`](file:///d:/GridSense/src/streaming_pipeline.py)
  - [`results/replay_benchmarks.csv`](file:///d:/GridSense/results/replay_benchmarks.csv)
  - [`docs/phases/phase-5-streaming.md`](file:///d:/GridSense/docs/phases/phase-5-streaming.md)
- **What Was Verified**:
  - **Full-Year Integer Conservation**:
    $$\text{Produced (1,218,383)} - \text{Dead-Letter (400)} - \text{Duplicates (200)} = \text{Cold Valid (1,217,783)}$$
  - HBase `meter_daily` row count: exactly 51,066 rows matching active building-days.
  - HBase `site_window_metrics` row count: 128,217 rows.
  - HBase `alerts` table row count: 11,880 alerts matching all 11,879 batch alerts 100% plus 1 boundary reading explained by 4-decimal precision rounding ($z = 12.99997 \to 13.0000$).
- **Key Results**: Measured full-year streaming throughput at **4,230.5 events/sec** (producer throughput **7,330.9 events/sec**) with zero data loss.

---

## Phase 6: Real Lake Analytics, Mission Control & Compliance

- **Goal**: Execute all 8 Spark SQL queries and RDD primitives over real lake data, update the Streamlit mission control console with real dynamic data (zero hardcoded numbers), author the comprehensive compliance matrix, and establish git remote merge governance.
- **What Was Built**:
  - Executed 8 Spark SQL analyses on 5.69M rows, documenting Query 1 top single readings and chilled water scaling caveats, slightly higher weekday demand (+14.2%), temperature correlations, and EUI screening (0 buildings $< 100\text{ m}^2$, 0 buildings annual EUI $> 1,000$).
  - Demonstrated 14 Spark Core RDD primitives on 2.55M rows (fleet electricity total: 472,868,783.86 kWh).
  - Enhanced Streamlit dashboard ([`src/dashboard.py`](file:///d:/GridSense/src/dashboard.py)) to load live HBase alerts, live sliding windows, forecasting scores, and multi-run replay benchmarks dynamically.
  - Authored [`docs/COMPLIANCE.md`](file:///d:/GridSense/docs/COMPLIANCE.md) mapping all lab requirements.
  - Established git governance: automated agent commits and pushes to `dev`; user merges `dev` into `main` on the remote host.
- **Key Files**:
  - [`src/dashboard.py`](file:///d:/GridSense/src/dashboard.py)
  - [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py)
  - [`src/rdd_pipeline.py`](file:///d:/GridSense/src/rdd_pipeline.py)
  - [`docs/COMPLIANCE.md`](file:///d:/GridSense/docs/COMPLIANCE.md)
  - [`results/spark_analytics/`](file:///d:/GridSense/results/spark_analytics/)
- **What Was Verified**:
  - Dashboard verified live on port 8501 using headless browser subagent with WebP session recording and screenshot captures.
  - Spark SQL vs. DuckDB cross-engine verification showed $0.0000$ discrepancy across 5.69M rows.
- **Key Results**: Platform fully complete, verified, audited, and compliant with all course requirements.
