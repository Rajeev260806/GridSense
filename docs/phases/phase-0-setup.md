# Phase 0: Machine Setup and Smoke Verification

**Phase Goal:** Achieve a verified, reproducible environment stack on the local machine before implementing application logic.

**Owner(s):** Member A + Member B  
**Status:** Done and Verified (2026-10-12)

---

## 1. Stack Specification

The following versions were validated and pinned for development:
- **Operating System**: Windows 11 (64-bit)
- **Python**: 3.10.20 (isolated virtual environment in `.venv/`)
- **JDK**: Eclipse Temurin OpenJDK 11.0.32.1 (portable in `jdk11/`)
- **Hadoop**: Apache Hadoop 3.3.6 Windows binaries (`winutils.exe` & `hadoop.dll` in `hadoop/bin/`)
- **Apache Spark**: 3.5.0 (`spark-sql-kafka-0-10_2.12:3.5.0`)
- **Apache Kafka**: 3.7.0 (KRaft single broker in Docker, port `9092`)
- **Apache HBase**: 2.1 (Standalone in Docker, Thrift port `9090`, UI `16010`, ZK `2181`)
- **DuckDB**: 0.9.2
- **Streamlit**: 1.29.0
- **Kafka Client**: `kafka-python==2.0.2`
- **HBase Client**: `happybase==1.2.0` (with `setuptools==69.5.1`)

---

## 2. Implementation Walkthrough

### 2.1 Virtual Environment
Python 3.13 was globally present, which is unsupported by PySpark 3.5.0. `uv` was utilized to deploy CPython 3.10 into `.venv`:
```powershell
uv venv --python 3.10 .venv
uv pip install -r requirements.txt --python .venv\Scripts\python.exe
```

### 2.2 Portable Java & Hadoop Binaries
To avoid requiring administrator privileges on Windows:
```powershell
curl.exe -L -o jdk11.zip "https://github.com/adoptium/temurin11-binaries/releases/download/jdk-11.0.32.1%2B1/OpenJDK11U-jdk_x64_windows_hotspot_11.0.32.1_1.zip"
tar -xf jdk11.zip
cmd.exe /c "ren jdk-11.0.32.1+1 jdk11"
del jdk11.zip
```
Hadoop 3.3.6 `winutils.exe` and `hadoop.dll` were downloaded into `hadoop/bin/`.

### 2.3 Docker Services
The Kafka and HBase services were initiated via `docker-compose.yml`:
```yaml
services:
  kafka:
    image: apache/kafka:3.7.0
    ports: ["9092:9092"]
  hbase:
    image: harisekhon/hbase:2.1
    ports: ["16010:16010", "9090:9090", "2181:2181"]
```

### 2.4 Mock Dataset Generation
To allow fast smoke tests without waiting to download the ~365 MB real BDG2 files, `tests/generate_mock_data.py` was executed, creating 17,544 rows per meter file in `data/raw/`:
- `electricity.csv`, `chilledwater.csv`, `steam.csv`, `hotwater.csv`
- `gas.csv`, `water.csv`, `irrigation.csv`, `solar.csv`
- `weather.csv`, `metadata.csv`

---

## 3. Smoke Test Verification

All checks defined in Phase 0 smoke test matrix passed:
```powershell
.\.venv\Scripts\python.exe tests/smoke_tests.py
```

| Test # | Description | Criteria | Result | Notes |
|---|---|---|---|---|
| 1 | Raw BDG2 File Listing | 8 meter files, weather, metadata present | **PASS** | Synchronous check in `tests/smoke_tests.py` |
| 2 | PySpark CSV Ingestion | Row count equals 17,544 | **PASS** | Synchronous check in `tests/smoke_tests.py` |
| 3 | Kafka Produce/Consume | 10 ordered messages processed | **PASS** | Synchronous check in `tests/smoke_tests.py` |
| 4 | Spark readStream from Kafka | Messages appear on stream | **PASS** | Skipped in sync script; verified via `src/streaming_skeleton.py` |
| 5 | HBase & Thrift Read/Write | Create `test_table`, put and read `row1` | **PASS** | Synchronous check in `tests/smoke_tests.py` |
| 6 | foreachBatch writes to HBase | 100 rows visible in HBase | **PASS** | Skipped in sync script; verified via `tests/test_stream_to_hbase.py` & V5-V7 |
| 7 | DuckDB Parquet Query | Query Spark Parquet directory | **PASS** | Synchronous check in `tests/smoke_tests.py` |
| 8 | Streamlit Page Serving | Responsive UI reading DuckDB & HBase | **PASS** | Verified via `tests/app.py` & `src/dashboard.py` (HTTP 200) |

*Note on Tests 4 & 6:* Tests 4 and 6 are streaming jobs that block indefinitely; they are deliberately skipped in `tests/smoke_tests.py` to keep the runner fast and synchronous, and are fully tested and validated in Phase 2 (`tests/test_stream_to_hbase.py`) and Phase 3 (`tests/test_phase3_member_b.py`).

---

## 4. Phase Completion Summary

Phase 0 provides a fully verified, self-contained development stack on this Windows workstation. All team members can reproduce this setup using the commands recorded in `docs/SETUP.md`.
