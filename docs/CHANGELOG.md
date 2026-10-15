# GridSense Changelog

All notable changes to the GridSense project will be documented in this file.
The format is based on Keep a Changelog.

---

## 2026-10-15, Implement Full-Year 2017 Streaming Replay Benchmark and Multi-Run Dashboard Analytics
- Branch: dev
- Phase: Phase 5 / Step D & Dashboard Finishing
- What changed:
  - Enhanced `src/producer_phase5.py` with `--full-year` flag and proportional fault injection (400 invalid, 200 duplicates, 100 late events across 1,217,683 clean electricity rows).
  - Optimized `src/streaming_pipeline.py` for full-year execution with `maxOffsetsPerTrigger=30000` and HappyBase Thrift batch size `batch_size=5000` across `meter_daily`, `site_window_metrics`, and `alerts`.
  - Executed Full-Year 2017 streaming replay benchmark through Kafka and Spark Structured Streaming with 1,218,383 total messages produced at 7,330.9 events/sec and processed at 4,230.5 events/sec across 41 micro-batches (288.0s active time).
  - Fully reconciled all outputs:
    - 400 dead-letter events segregated (100% of malformed/negative/null/missing ts events).
    - 200 duplicate events dropped by 2h watermark deduplication.
    - 1,217,783 cold storage valid events (1,217,683 clean + 100 late events; 100% distinct `event_id`s).
    - 51,066 HBase `meter_daily` rows (exact match for 51,066 distinct building-days across 150 active buildings).
    - 128,217 HBase `site_window_metrics` rows (6h sliding window / 1h slide).
    - 11,880 HBase `alerts` rows: all 11,879 batch detector electricity alerts matched (100% recall) with exactly 1 boundary event added (`Lamb_education_Philomena` at 2017-12-08 03:30:00 where unrounded $z = 12.99997$ rounded to $13.0000$ in 4-decimal precision).
  - Saved multi-run benchmarks to `results/replay_benchmarks.csv` with settings and throughputs (Month: `maxOffsetsPerTrigger: 15000`, 1,718.7 eps; Year: `maxOffsetsPerTrigger: 30000`, `batch_size: 5000`, 4,230.5 eps).
  - Updated `src/dashboard.py` to dynamically load `results/replay_benchmarks.csv`, displaying both runs, comparative table, and active HBase state banner.
  - Updated `docs/phases/phase-5-streaming.md`, `docs/PROGRESS.md`, and `docs/COMPLIANCE.md`.
- Files:
  - Added: `results/replay_benchmarks.csv`
  - Modified: `src/producer_phase5.py`, `src/streaming_pipeline.py`, `src/dashboard.py`, `docs/phases/phase-5-streaming.md`, `docs/PROGRESS.md`, `docs/COMPLIANCE.md`, `docs/CHANGELOG.md`
- How verified: Executed full-year replay and pipeline; queried DuckDB cold storage, dead-letter, and HappyBase tables; verified 100% reconciliation and exact mathematical parity.

## 2026-10-15, Implement Phase 6 Spark Real Lake Analytics, RDD Primitives, Dynamic Dashboard, and Compliance Matrix
- Branch: dev
- Phase: Phase 6 / Analytics, Dashboard Finishing & Course Compliance
- What changed:
  - Updated `src/forecasting.py` to save evaluated model and baseline metrics to `results/forecast_scores.csv` with zero typed-in numbers. Verified metrics: Persistence $R^2 = 0.9910$, Yesterday baseline $R^2 = 0.6714$, Day-Ahead Linear Regression $\text{RMSE} = 144.87$ ($R^2 = 0.7625$), Day-Ahead Random Forest $\text{RMSE} = 54.77$ ($R^2 = 0.9661$).
  - Enhanced Streamlit Mission Control (`src/dashboard.py`) to dynamically query `data/real_lake/alerts_history/` and `results/forecast_scores.csv` with no hardcoded figures:
    - Tab 1: Rendered audited 2017 alert breakdown dynamically with reconciled alert rates (electricity 0.976%, chilled water 0.733%, gas 2.651%, water 2.781%, solar 11.762%, hot water 0.094%, steam 0.024%; Total: 25,656 alerts).
    - Tab 3: Dynamically loaded forecasting scores with split selector.
  - Enhanced `src/spark_sql_analyses.py` and regenerated `results/spark_analytics/`:
    - Query 1: Mapped top 10 single readings per meter type and confirmed that the 44.48-billion chilled water total is likely a unit or scaling issue in the source data, not verified, and `Eagle_education_Peter` is excluded from chilled water comparisons; reported strictly per meter type without summing across types.
    - Query 3: Updated wording to "slightly higher" (192.05 kWh weekday vs 168.20 kWh weekend, +14.2% delta).
    - Query 4: Quantified temperature correlations for chilled water (+0.6580 per-building average, +0.7107 median, up to +0.9277) and electricity (+0.1053 per-building average, +0.0836 median).
    - Query 5: Showed floor area for top EUI building (`Robin_education_Audrea`, 2,584.0 m², 2-year cumulative EUI 1,947.52 kWh/m², annual EUI 973.76 kWh/m²/yr), verified quality flags (0 buildings with area < 100 m²; exactly 0 buildings with annual EUI > 1,000 kWh/m²/yr), and described high values as unverified, possibly wrong floor area or specialized loads.
    - Cross-verified per-meter totals against DuckDB with 0.0000 discrepancy across 5.69M rows.
  - Demonstrated all syllabus Spark Core RDD primitives on 2.55M rows via `src/rdd_pipeline.py`.
  - Authored comprehensive compliance checklist in `docs/COMPLIANCE.md` mapping all requirements in `Lab Package_Instructions.docx.md`.
  - Updated `AGENT_RULES.md` and `docs/DECISIONS.md` (Decision 8) recording workflow change: tool commits and pushes to dev only; user merges dev into main on remote.
- Files:
  - Added: `docs/COMPLIANCE.md`, `results/forecast_scores.csv`, `results/spark_analytics/*`
  - Modified: `src/forecasting.py`, `src/spark_sql_analyses.py`, `src/rdd_pipeline.py`, `src/dashboard.py`, `docs/PROGRESS.md`, `docs/CHANGELOG.md`, `docs/DECISIONS.md`, `AGENT_RULES.md`
- How verified: Executed `src/spark_sql_analyses.py` (0.0000 diff with DuckDB), executed `src/rdd_pipeline.py` (fleet total 472,868,783.86 kWh), ran `src/forecasting.py`, and verified Streamlit dashboard on port 8501.

## 2026-10-15, Implement Phase 5 Step C 1-Month (June 2017) Production Streaming Replay Benchmark
- Branch: dev
- Phase: Phase 5 / Production Replay & Real-Time Streaming
- What changed:
  - Enhanced `src/producer_phase5.py` to support arbitrary date intervals via CLI (`--start`, `--end`, `--seed`), reading from `clean_long/meter_type=electricity/year=2017/*/*.parquet`, and scaling fault injection proportionally for monthly replays.
  - Optimized `src/streaming_pipeline.py` with `maxOffsetsPerTrigger=15000` and concurrent await loop for high-throughput micro-batch processing.
  - Executed 1-month (June 2017) production replay through Kafka and Spark Streaming with 101,405 total messages (101,265 clean + 80 invalid + 40 duplicates + 20 late events).
  - Cross-verified: 80 dead-letter events segregated, 40 duplicates dropped, 101,285 cold storage valid events (100% unique), 4,251 `meter_daily` rows (138 bldgs × 30d + 3 bldgs × 29d + 2 bldgs × 12d), 10,837 `site_window_metrics` rows, and **exactly 808 HBase alerts matching the batch detector for June 2017 1-to-1**.
  - Measured throughput: Kafka producer achieved 7,865.7 events/sec; PySpark Structured Streaming consumer achieved ~1,718.7 events/sec across 7 micro-batches.
  - Updated documentation in `docs/phases/phase-5-streaming.md` and `docs/PROGRESS.md`.
- Files:
  - Modified: `src/producer_phase5.py`, `src/streaming_pipeline.py`, `docs/phases/phase-5-streaming.md`, `docs/PROGRESS.md`
- How verified: Executed 1-month replay benchmark; audited DuckDB cold storage, dead-letter, and HBase tables (`meter_daily`, `site_window_metrics`, `alerts`); confirmed 100% exact equality and reconciliation.

## 2026-10-15, Implement Phase 5 Step B 1-Week Production Streaming Replay and Real-Time Anomaly Detection
- Branch: dev
- Phase: Phase 5 / Production Replay & Real-Time Streaming
- What changed:
  - Created `src/producer_phase5.py` replaying one week of 2017 electricity readings (June 5–11, 2017; 23,663 clean readings across 141 active buildings in the 150-building subset) into Kafka topic `energy_readings` with injected streaming faults (5 corrupt JSON, 5 negative readings, 5 null readings, 5 missing timestamps, 10 duplicate events, 5 late events; total 23,698 events).
  - Enhanced `src/streaming_pipeline.py` with stream-static join against 2016 `baseline_how`, computing z-scores in near-real-time using Spark's hour-of-week formula and default threshold $|z| \ge 13.0$, and sinking alerts to HBase table `alerts` using reverse-timestamp row key (`rev(t)|building_id`).
  - Implemented dynamic site extraction (`building_id.split('_')[0]`) for 6h sliding window / 1h slide aggregations in HBase `site_window_metrics`.
  - Cross-verified: 20 dead-letter events segregated, 0 duplicates in cold storage (23,668 valid events exact match), 987 `meter_daily` rows (141 buildings × 7 days exact match), 2,595 `site_window_metrics` rows, and **exactly 177 HBase alerts matching the batch anomaly detector 1-to-1**.
  - Measured throughput: Kafka producer achieved 7,110.2 events/sec; PySpark Structured Streaming consumer achieved ~1,050 events/sec.
  - Added documentation in `docs/phases/phase-5-streaming.md` and updated `docs/PROGRESS.md`.
- Files:
  - Added: `src/producer_phase5.py`, `docs/phases/phase-5-streaming.md`
  - Modified: `src/streaming_pipeline.py`, `docs/PROGRESS.md`
- How verified: Executed `src/producer_phase5.py` and `src/streaming_pipeline.py`; verified HBase `alerts` (177 rows), `meter_daily` (987 rows), `site_window_metrics` (2,595 rows), cold storage (23,668 valid, 0 dups), and dead-letter (20 invalid).

## 2026-10-15, Implement Phase 4 Q3 Z-Score Anomaly Detector Against Baseline Hour-of-Week
- Branch: dev
- Phase: Phase 4 / Stream-Static Anomaly Detection
- What changed:
  - Created `src/anomaly_detector.py` implementing an analytical batch job for stream-static z-score anomaly detection against 2016 `baseline_how` profiles for the 150 ML forecasting buildings, evaluated exclusively on 2017 observations to prevent data leakage (the streaming version of this join will be integrated into Spark Streaming in Phase 5).
  - Fully reconciled 2017 lake readings (2,695,828 total clean): 17,167 with no baseline row (Peacock secondary meters starting in 2017) + 79,964 skipped for zero/null std (1,578 inactive slots in 2016 across 17 secondary series) + 2,598,697 evaluated readings = 2,695,828.
  - Resolved 0-indexed DuckDB `DAYOFWEEK` Sunday offset (`DAYOFWEEK * 24 + HOUR`), fully evaluating all 1,217,683 electricity readings in 2017 with 0 unjoined and 0 zero-variance slots (explaining the earlier ~360k gap caused by negative Sunday HOW indices).
  - Documented known limitation that the hour-of-week profile ignores seasonality; evaluated alert rates across candidate thresholds ($|z| \in [3, 4, 5, 6, 13]$) and selected default threshold $|z| \ge 13.0$ flagging 25,656 alerts (0.987%, under 1%) to filter out seasonal drift and isolate true equipment anomalies.
  - Added verification test in `tests/test_anomaly_detector.py` recomputing z-scores by hand for 5 random readings and asserting exact match with detector output ($< 10^{-4}$).
  - Persisted partitioned alerts history to `data/real_lake/alerts_history/` by `meter_type` and `year` in 1.35 seconds.
  - Updated `docs/phases/phase-4-forecasting.md` and `docs/PROGRESS.md`.
- Files:
  - Added: `src/anomaly_detector.py`, `tests/test_anomaly_detector.py`
  - Modified: `docs/phases/phase-4-forecasting.md`, `docs/PROGRESS.md`, `tests/test_real_lake.py`
- How verified: Executed `src/anomaly_detector.py` scoring 2.60M readings in 1.42s; verified exact mathematical reconciliation; verified top 10 buildings; passed `tests/test_anomaly_detector.py` (PASS), `tests/test_real_lake.py` (V1–V5 PASS), and `tests/test_phase3_member_a.py` (V1–V4 PASS).


## 2026-10-15, Implement Phase 4 Machine Learning Forecasting and Day-Ahead Variant
- Branch: dev
- Phase: Phase 4 / Machine Learning Forecasting
- What changed:
  - Created single self-contained script `src/forecasting.py` for pooled electricity forecasting across the 150 ML subset.
  - Implemented timestamp temporal joins (`ts = lag_ts + INTERVAL X HOUR`) in DuckDB to produce `features_electricity.parquet` (2.46M rows) with calendar (`hour`, `dow`, `month`), weather (`airTemperature`, `rel_humidity`), and lag features (`lag_1`, `lag_24`, `lag_168`).
  - Evaluated both hourly models (with `lag_1`) and day-ahead variants (excluding `lag_1`, using only `lag_24`, `lag_168`, calendar, and weather features) using PySpark ML `LinearRegression` and `RandomForestRegressor`.
  - Documented findings: models with `lag_1` do not beat the 1-hour persistence baseline due to serial autocorrelation; Random Forest underperforms Linear Regression on hourly forecasts due to pooled scale variance across buildings; day-ahead models beat the yesterday baseline on RMSE and R² but not on MAE (17.07 for yesterday vs 20.94 for Random Forest and 21.79 for Linear Regression); day-ahead Linear Regression dropped from R² 0.979 on validation to 0.76 on 2017 due to instability on a few large-load buildings (not investigated further).
  - Added comprehensive Phase 4 documentation in `docs/phases/phase-4-forecasting.md` and updated `docs/PROGRESS.md`.
- Files:
  - Added: `src/forecasting.py`, `docs/phases/phase-4-forecasting.md`
  - Modified: `docs/PROGRESS.md`
- How verified: Executed `src/forecasting.py` in 92.7 seconds across 2.46M records; verified evaluations across Train (1,048,703), Val (213,628), Test 2017 (1,197,650), and Test >=80% (1,155,737).

## 2026-10-15, Implement Real BDG2 Batch ETL, 2016 Baseline, and Warehouse Views on Real Lake
- Branch: dev
- Phase: Phase 2 / Lakehouse Batch Pipeline & Aggregates
- What changed:
  - Updated `src/batch_etl.py` to support `--real` flag, loading target building IDs from `config/ml_subset_150_ids.txt` and `config/lake_extras_irrigation_ids.txt` (158 buildings total).
  - Implemented column pre-filtering before Spark `stack()` unpivot, reducing the wide unpivot from 1,578 building columns down to 152 for electricity (>90% reduction in Catalyst expression complexity).
  - Aligned relative humidity derivation with CONTRACT.md using the standard Magnus psychrometric formula ($17.625 / 243.04$).
  - Executed batch ETL across all 8 meter types plus weather and metadata in 57.8 seconds, generating exactly 5,694,410 clean Parquet records in `data/real_lake/clean_long/` partitioned by `meter_type / year / month`.
  - Built 2016-only `baseline_how` in `src/aggregates.py` restricted to the 150 ML forecasting buildings (excluding extras), generating 321 active meter series (53,928 rows) with all 168 hours of the week represented.
  - Initialized DuckDB analytical warehouse in `src/duckdb_warehouse.py` (`data/warehouse.duckdb`) pointing views and dimensions to `data/real_lake/`.
  - Added dedicated verification suite `tests/test_real_lake.py` with checks V1–V5 validating total clean rows (5,694,410), per-meter counts, 158 distinct buildings, 17 distinct sites, zero negative/null values, weather relative humidity bounds, and baseline integrity.
  - Reconciled meter coverage: documented that `Bobcat_education_Alissa` has 0 non-null values in raw `water.csv` (11 active buildings in clean lake), and 5 secondary meter series at site `Peacock` have no 2016 readings (yielding 321 series in baseline_how vs 326 total series across 2016–2017).
  - Clarified documentation: the 150 forecasting buildings are audited for $\ge 95\%$ completeness in 2016 only; in 2017 the mean completeness is 92.7% with early stop drop-offs; forecast evaluation scores use only buildings with at least 80% of 2017 data (135 buildings).
  - Added Decision 7 to `docs/DECISIONS.md` explaining column pre-filtering trade-offs and rationale.
  - Updated `docs/ARCHITECTURE.md`, `CONTRACT.md`, and `docs/PROGRESS.md`.
- Files:
  - Added: `tests/test_real_lake.py`
  - Modified: `src/batch_etl.py`, `src/aggregates.py`, `src/duckdb_warehouse.py`, `CONTRACT.md`, `docs/ARCHITECTURE.md`, `docs/DECISIONS.md`, `docs/PROGRESS.md`
- How verified: Executed `tests/smoke_tests.py` (PASS), `tests/test_phase3_member_a.py` (V1–V4 PASS), and `tests/test_real_lake.py` (V1–V5 PASS).

## 2026-10-14, Add Panther irrigation lake extras and synchronize all documentation with real BDG2 figures
- Branch: dev
- Phase: Phase 1 Contract & Pipeline Integration
- What changed:
  - Audited all 37 Panther irrigation meter buildings in `data/real_raw/irrigation.csv`; confirmed 19 buildings have $\ge 95\%$ valid hours in 2016 with max gaps $\le 6$ hours, and 8 buildings maintain $\ge 95\%$ valid hours across both 2016 and 2017.
  - Implemented Option A: Added the 8 high-completeness Panther irrigation buildings to `config/lake_extras_irrigation_ids.txt` as lake-only extras, bringing the data lake to 17 sites (16 forecasting sites plus Panther) and 158 total buildings (out of 19 BDG2 sites) so all 8 BDG2 meter types have real physical representation without corrupting the 150-building ML forecasting set.
  - Labeled reading counts accurately: 5,694,410 raw non-null meter readings counted directly from the BDG2 CSV files across 2016–2017 for the 158 lake buildings (5,477,047 for the 150 forecasting buildings).
  - Updated `CONTRACT.md` to clearly define 150 forecasting buildings plus 8 lake-only extras; confirmed and documented that Kafka producer currently replays electricity only.
  - Added Decision 6 to `docs/DECISIONS.md` documenting Option A trade-offs and rationale.
  - Comprehensive documentation consistency sweep across all files: corrected legacy claims ("3 sites" -> 16 balanced sites in ML subset, 17 in lake, 19 in BDG2; "5 GB" -> ~365 MB real BDG2 payload; "all 8 meter types for 150 buildings" -> stratified meter coverage with 8 irrigation lake extras).
  - Clarified that in `tests/smoke_tests.py`, streaming smoke tests 4 and 6 are skipped to prevent blocking the synchronous test runner, and are fully tested and validated via `src/streaming_skeleton.py`, `tests/test_stream_to_hbase.py`, and `tests/test_phase3_member_b.py`.
  - Added permanent documentation consistency rule and plain English commit message style rule to `AGENT_RULES.md` (no type/scope prefix, no member names).
  - Updated `src/dashboard.py` metrics, status, and smoke test status ("8 / 8 Passing: 6 sync, 2 via dedicated test suites").
- Files:
  - Added: `config/lake_extras_irrigation_ids.txt`
  - Modified: `CONTRACT.md`, `GridSense_Phase_Plan.md`, `AGENT_RULES.md`, `README.md`, `src/dashboard.py`, `tests/smoke_tests.py`, `tests/generate_mock_data.py`, `docs/PROGRESS.md`, `docs/ARCHITECTURE.md`, `docs/DECISIONS.md`, `docs/SETUP.md`, `docs/phases/phase-0-setup.md`, `docs/phases/phase-1-contract.md`, `.gitignore`
- How verified: Executed `tests/smoke_tests.py` (PASS), `tests/test_stream_to_hbase.py` (PASS), `tests/test_phase3_member_b.py` (PASS), and verified DuckDB and HBase reads for smoke test 8.
- Commit: ad01359

## 2026-10-13, Ingest Real BDG2 Dataset, 95% Completeness Audit, and 16-Site Capped 150 ML Subset (Part 1)
- Type: feat | docs | script
- Branch: dev
- Phase: Phase 1 & Data Pipeline Integration
- Owner: Both (Member A & Member B)
- What changed:
  - Created automated downloader `scripts/download_bdg2.py` downloading all 10 real BDG2 files (8 meter types, weather, metadata totaling ~365 MB uncompressed, 53,561,832 wide readings) into isolated directory `data/real_raw/`.
  - Implemented 95% completeness audit on 2016 electricity hourly readings across 8,784 calendar hours ($\ge 8,345/8,784$ valid hours) with balanced site cap ($\le 22$ buildings per site).
  - Persisted finalized 150-building ML subset across 16 balanced sites in `config/ml_subset_150_ids.txt` and `config/ml_subset_150_metadata.csv`.
  - Corrected documentation regarding BDG2 payload size (~365 MB vs 5 GB), raw vs cleaned specifics, ASHRAE Kaggle folder isolation, and derived relative humidity psychrometric Magnus formula.
- Files:
  - Added: `scripts/download_bdg2.py`, `src/select_subset.py`, `config/ml_subset_150_ids.txt`, `config/ml_subset_150_metadata.csv`
  - Modified: `CONTRACT.md`, `docs/DECISIONS.md`, `docs/PROGRESS.md`, `docs/SETUP.md`, `docs/phases/phase-0-setup.md`, `docs/phases/phase-1-contract.md`
- How verified: Verified 150 building IDs are strictly distinct and each has $\ge 8,345$ valid 2016 electricity hours (min = 8,351 hours); all test suites passing.
- Commit: 4719704

## 2026-10-13, Complete Phase 3 Core Pipelines: Warehouse, SQL, RDD, and Streaming Q1-Q2
- Type: feat | test | docs
- Branch: dev
- Phase: Phase 3 (Core Pipelines)
- Owner: Both (Member A & Member B)
- What changed:
  - Member A: Built analytical aggregates in `src/aggregates.py` (`agg_building_daily`, `agg_site_hourly`, and `baseline_how` strictly 2016 only); built DuckDB warehouse in `src/duckdb_warehouse.py` (`data/warehouse.duckdb`) with views and dimension tables; implemented PySpark RDD pipeline in `src/rdd_pipeline.py` demonstrating all mandatory primitives (`textFile`, `filter`, `map`, `flatMap`, `reduceByKey`, `aggregateByKey`, `sortBy`, `takeOrdered`, `distinct`, `join`, `broadcast`, `accumulator`, `cache`, `toDebugString`); implemented 8 Spark SQL analyses in `src/spark_sql_analyses.py` with cross-verification in DuckDB.
  - Member B: Built chronological 2017 lake replay producer in `src/producer_phase3.py` with seeded streaming fault injection; implemented PySpark Structured Streaming pipeline in `src/streaming_pipeline.py` running Query 1 (2h watermark deduplication, dead-letter routing to `data/cold/dead_letter`, cold storage to `data/cold/events`, HBase sync to `meter_daily`) and Query 2 (6h sliding window with 1h slide aggregated into HBase `site_window_metrics`).
  - Verification: Automated checks V1–V4 in `tests/test_phase3_member_a.py` and checks V5–V7 in `tests/test_phase3_member_b.py` passing 100%.
- Files:
  - Added: `src/aggregates.py`, `src/duckdb_warehouse.py`, `src/rdd_pipeline.py`, `src/spark_sql_analyses.py`, `src/producer_phase3.py`, `src/streaming_pipeline.py`, `tests/test_phase3_member_a.py`, `tests/test_phase3_member_b.py`, `docs/phases/phase-3-core-pipelines.md`
  - Modified: `GridSense_Phase_Plan.md`, `docs/PROGRESS.md`
- How verified: Executed Member A tests `tests/test_phase3_member_a.py` (V1–V4 passed) and Member B tests `tests/test_phase3_member_b.py` (V5–V7 passed).
- Commit: b4474f2

## 2026-10-12, Complete Phase 2 Batch ETL to Parquet Lake and Kafka-HBase Streaming Skeleton
- Type: feat | test | docs
- Branch: dev
- Phase: Phase 2 (Parallel Build: Lake and Streaming Skeleton)
- Owner: Both (Member A & Member B)
- What changed:
  - Member A: Built `src/batch_etl.py` which unpivots wide raw meter CSVs into `clean_long` format using Spark SQL `stack()`, standardizes types, validates readings, cleans metadata and weather, and writes 280,704 rows partitioned by `meter_type`, `year`, and `month` to `data/lake/clean_long/`.
  - Member B: Created Kafka topic `energy_readings` with 3 partitions; initialized HBase tables `meter_daily`, `site_window_metrics`, and `alerts` in `src/hbase_client.py`; built Kafka replay producer in `src/producer.py`; built Spark Structured Streaming consumer in `src/streaming_skeleton.py` persisting micro-batches to HBase `meter_daily`.
  - Verified Parquet lake via DuckDB in `tests/test_lake.py` and verified streaming events in HBase via HappyBase in `tests/test_stream_to_hbase.py`.
- Files:
  - Added: `src/batch_etl.py`, `src/hbase_client.py`, `src/producer.py`, `src/streaming_skeleton.py`, `tests/test_lake.py`, `tests/test_stream_to_hbase.py`
  - Modified: `GridSense_Phase_Plan.md`, `docs/PROGRESS.md`, `docs/phases/phase-2-parallel-build.md`
- How verified: Executed `tests/test_lake.py` (all 8 meter tables queried cleanly in DuckDB) and `tests/test_stream_to_hbase.py` (hourly rows verified in HBase `meter_daily`).
- Commit: 9671889

## 2026-10-12, Complete Phase 0 Environment Setup and Phase 1 Smoke Verification
- Type: feat | chore | docs
- Branch: dev
- Phase: Phase 0 (Environment) & Phase 1 (Interface Contract)
- Owner: Both (Member A & Member B)
- What changed:
  - Created isolated Python 3.10 virtual environment using `uv` to resolve PySpark incompatibilities with Python 3.13.
  - Installed all pinned dependencies from `requirements.txt` and added `setuptools<70` to provide `pkg_resources` required by `happybase`.
  - Downloaded and extracted Eclipse Temurin OpenJDK 11 locally in `jdk11/` and set `JAVA_HOME`.
  - Downloaded Hadoop 3.3.6 Windows binaries (`winutils.exe` and `hadoop.dll`) into `hadoop/bin/` and set `HADOOP_HOME`.
  - Started Apache Kafka (KRaft on port 9092) and Apache HBase (standalone with Thrift on 9090 and UI on 16010) via Docker Compose.
  - Generated mock raw BDG2 dataset (8 meter types, weather, metadata) in `data/raw/` and dev slice in `data/dev/tiny_slice.parquet`.
  - Configured `PYSPARK_PYTHON` in `smoke_tests.py` to prevent Windows Microsoft Store app execution alias intercepting PySpark worker processes.
  - Fixed DuckDB Parquet directory query glob pattern in `tests/smoke_tests.py` and `tests/app.py`.
  - Verified and passed all 8 smoke tests in `tests/smoke_tests.py`.
  - Built and launched the GridSense Mission Control & Progress Dashboard (`src/dashboard.py`) on Streamlit port 8501.
  - Established documentation suite under `docs/` (`PROGRESS.md`, `CHANGELOG.md`, `ARCHITECTURE.md`, `SETUP.md`, `DECISIONS.md`, `TROUBLESHOOTING.md`, `phases/phase-0-setup.md`, `phases/phase-1-contract.md`).
- Files:
  - Added: `src/dashboard.py`, `docs/PROGRESS.md`, `docs/CHANGELOG.md`, `docs/ARCHITECTURE.md`, `docs/SETUP.md`, `docs/DECISIONS.md`, `docs/TROUBLESHOOTING.md`, `docs/phases/phase-0-setup.md`, `docs/phases/phase-1-contract.md`
  - Modified: `GridSense_Phase_Plan.md`, `requirements.txt`, `tests/app.py`, `tests/smoke_tests.py`, `README.md`
- How verified: Executed `.\.venv\Scripts\python.exe tests/smoke_tests.py` (all tests passed) and verified Streamlit HTTP response (HTTP 200 OK on `http://localhost:8501`).
- Commit: 75500cf
