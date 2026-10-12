# GridSense Changelog

All notable changes to the GridSense project will be documented in this file.
The format is based on Keep a Changelog.

---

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
