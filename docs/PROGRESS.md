# GridSense: Master Progress Log

This document tracks the live implementation status of the GridSense platform across all development phases.

**Last Updated:** 2026-10-12  
**Active Branch:** `dev`  
**Current Phase:** Phase 0 & Phase 1 Complete, Preparing for Phase 2

---

## 1. Phase Status Summary

| Phase | Name | Owner | Status | Done When |
|---|---|---|---|---|
| **P0** | Machine Setup and Smoke Tests | Both | **Done & Verified** | All 8 smoke tests pass on local machine |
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
- [x] Run and pass all smoke tests in `tests/smoke_tests.py`:
  - Test 1 (Data presence): **Passed**
  - Test 2 (Spark CSV reading): **Passed**
  - Test 3 (Kafka produce/consume): **Passed**
  - Test 5 (HBase table creation & read/write): **Passed**
  - Test 7 (DuckDB reading Spark-written Parquet): **Passed**
  - Test 8 (Streamlit application serving): **Passed**
- [x] Launch Mission Control Streamlit Dashboard (`src/dashboard.py`) on `http://localhost:8501`. *(Done: 2026-10-12)*

---

### Phase 1: Architecture and Interface Contract (A + B)
- [x] Define data subsets: dev slice (`site_1`, `building_1`, `building_2`), ML subset (150 buildings across 17 sites, seed 42 in `config/ml_subset_150_ids.txt`). *(Done: 2026-10-12)*
- [x] Establish streaming producer defaults: 7-day replay window, 2-second tick interval, 1% fault rate, 2% anomaly rate. *(Done: 2026-10-12)*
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
- [x] **E4**: Validate readings against physical thresholds and write rejected rows with failure reasons.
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
