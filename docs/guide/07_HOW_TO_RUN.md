# 07: How to Run — Step-by-Step Operator's Manual

> **In short:**  
> 1. Running GridSense requires Docker (for Kafka and HBase) and Python 3.10 with our portable OpenJDK 11 and Hadoop winutils.  
> 2. Every pipeline stage is executed in a strict, deterministic sequence from data ingestion and ETL to streaming replay and tests.  
> 3. This guide gives you the exact commands to run, expected outputs, execution runtimes, and troubleshooting fixes.

---

## 1. Prerequisites & Environment Check

Before executing the pipeline, ensure the following tools are installed:
- **Operating System**: Windows 10/11 (PowerShell), or Linux/macOS with standard terminal.
- **Docker Desktop**: Must be running with Linux containers enabled.
- **Python**: Version 3.10 (managed via `.venv`).
- **Portable Java & Hadoop**: GridSense bundles portable OpenJDK 11 in `jdk11/` and Hadoop 3.3.6 winutils in `hadoop/bin/` so you do not need to install them system-wide.

Verify your environment in PowerShell:
```powershell
Test-Path jdk11\bin\java.exe
Test-Path hadoop\bin\winutils.exe
docker --version
```

---

## 2. Python Virtual Environment Setup

From the repository root directory:
```powershell
# Using uv (fastest):
uv venv --python 3.10 .venv
.\.venv\Scripts\activate
uv pip install -r requirements.txt

# Or using standard python:
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
```

---

## 3. Exact Execution Order & Expected Outputs

Execute these 9 steps in order:

### Step 1: Start Docker Infrastructure Containers
Starts Kafka 3.7.0 in KRaft mode and Apache HBase 2.1 Standalone:
```powershell
docker-compose up -d
```
- **Runtime**: ~5–10 seconds.
- **Expected Output**:
  ```text
  Container gridsense-kafka-1  Started
  Container gridsense-hbase-1  Started
  ```
- **Health Verification**: Run `docker ps` to verify:
  - Kafka listening on port `9092`.
  - HBase Thrift listening on port `9090` and Web UI on port `16010`.

---

### Step 2: Ingest Raw BDG2 Dataset (If Not Already Present)
Downloads the 10 raw CSV files (~365 MB uncompressed) from the Building Data Genome 2 repository into `data/real_raw/`:
```powershell
.\.venv\Scripts\python.exe scripts/download_bdg2.py
```
- **Runtime**: ~1–2 minutes (depends on internet speed).
- **Expected Output**: Confirms presence of `electricity.csv`, `chilledwater.csv`, `steam.csv`, `hotwater.csv`, `gas.csv`, `water.csv`, `irrigation.csv`, `solar.csv`, `weather.csv`, and `metadata.csv`.

---

### Step 3: Run PySpark Batch Lakehouse ETL
Cleans raw wide CSVs, filters to the 158 target buildings, calculates psychrometric relative humidity via the August-Roche-Magnus formula, and generates the 2016 `baseline_how` profile:
```powershell
.\.venv\Scripts\python.exe src/batch_etl.py --real
```
- **Runtime**: ~58 seconds.
- **Expected Output**:
  ```text
  [ETL] Total clean lake rows generated: 5,694,410
  [ETL] Baseline HOW profile generated: 53,928 rows across 321 active series
  [ETL] Weather records cleaned: 331,166 rows
  ```

---

### Step 4: Machine Learning Demand Forecasting
Extracts lag features, trains Linear Regression and Random Forest models on 2016 data, and evaluates against 2017 out-of-sample data:
```powershell
.\.venv\Scripts\python.exe src/forecasting.py
```
- **Runtime**: ~45–60 seconds.
- **Expected Output**:
  ```text
  Hourly Persistence Test R²: 0.9910, MAE: 7.78
  Day-Ahead Random Forest Test R²: 0.9661, RMSE: 54.77
  Saved forecast evaluation metrics to results/forecast_scores.csv
  ```

---

### Step 5: Batch Z-Score Anomaly Detection
Scores all 2,695,828 clean 2017 readings against the 2016 `baseline_how` profile using threshold $|z| \ge 13.0$:
```powershell
.\.venv\Scripts\python.exe src/anomaly_detector.py
```
- **Runtime**: ~15–20 seconds.
- **Expected Output**:
  ```text
  Reconciliation: 17,167 no baseline + 79,964 zero/null std + 2,598,697 evaluated = 2,695,828 (EXACT MATCH)
  Total alerts flagged (|z| >= 13.0): 25,655 (0.987% fleet rate)
  Alerts saved to data/real_lake/alerts_history/
  ```

---

### Step 6: Spark SQL Analytics & Core RDD Primitives
Executes the 8 business intelligence analyses and distributed RDD transformations:
```powershell
.\.venv\Scripts\python.exe src/spark_sql_analyses.py
.\.venv\Scripts\python.exe src/rdd_pipeline.py
```
- **Runtime**: ~30 seconds total.
- **Expected Output**:
  ```text
  Query 1 cross-engine diff with DuckDB: 0.0000 across all 8 meter types
  RDD total electricity consumption computed: 472,868,783.86 kWh
  Saved query CSV outputs to results/spark_analytics/
  ```

---

### Step 7: Production Streaming Replay Benchmark

1. **Replay Producer (Full-Year 2017)**:
   ```powershell
   .\.venv\Scripts\python.exe src/producer_phase5.py --full-year
   ```
   - **Runtime**: ~166 seconds (~2.8 minutes).
   - **Expected Output**:
     ```text
     Clean Lake Readings Sent: 1,217,683
     Injected Malformed: 400 | Duplicates: 200 | Late: 100
     Total Messages Produced: 1,218,383
     Producer Throughput: 7,330.9 events/sec
     ```

2. **PySpark Structured Streaming Pipeline**:
   ```powershell
   .\.venv\Scripts\python.exe src/streaming_pipeline.py --duration 360 --threshold 13.0
   ```
   - **Runtime**: ~288 seconds active streaming processing (41 micro-batches).
   - **Expected Output**:
     ```text
     Micro-batches processed: 41
     Dead-letter segregated: 400
     Cold storage valid persisted: 1,217,783 (100% unique)
     HBase meter_daily rows: 51,066
     HBase site_window_metrics rows: 128,217
     HBase alerts sunk: 11,880
     Streaming Consumer Throughput: 4,230.5 events/sec
     ```

---

### Step 8: Run Automated Regression Tests
Verifies all data invariants and regression suites:
```powershell
.\.venv\Scripts\python.exe tests/test_real_lake.py
.\.venv\Scripts\python.exe tests/test_anomaly_detector.py
.\.venv\Scripts\python.exe tests/smoke_tests.py
.\.venv\Scripts\python.exe tests/test_phase3_member_a.py
```
- **Runtime**: ~40 seconds total.
- **Expected Output**:
  ```text
  ALL Real Lake Verification Checks V1 - V5 PASSED SUCCESSFULLY!
  PASS: test_anomaly_detector_hand_recomputation passed successfully.
  SUCCESS Pass: All smoke tests passed.
  ALL Member A checks V1 - V4 PASSED SUCCESSFULLY!
  ```

---

### Step 9: Launch Mission Control Dashboard
Starts the interactive operations console:
```powershell
.\.venv\Scripts\streamlit.exe run src/dashboard.py
```
- **Runtime**: Instant (< 2 seconds).
- **Expected Output**: Streamlit opens in your browser at `http://localhost:8501`.

---

## 4. Troubleshooting & Common Pitfalls

| Symptom | Root Cause | Solution |
| :--- | :--- | :--- |
| **Port 9092 or 9090 already in use** | A local Kafka or HBase container was left running from a previous session. | Run `docker-compose down` and then `docker-compose up -d`. |
| **`No module named 'happybase'` or `pyspark`** | Script was executed with system Python rather than the virtual environment. | Ensure you call `.\.venv\Scripts\python.exe <script>`. |
| **HBase connection timeout (`TTransportException`)** | The HBase Thrift daemon is still initializing inside the container. | Wait 10 seconds and test with `Test-NetConnection -Port 9090 -ComputerName localhost`. |
| **`winutils.exe` not found error in Spark** | Environment variables `HADOOP_HOME` or `JAVA_HOME` are missing. | Our scripts automatically detect `hadoop/` and `jdk11/` in the repo root; ensure those folders exist. |
| **Cold storage record count mismatch** | Old test files remain in `data/cold/events/` from prior unit tests. | Delete `data/cold/events/*` and `data/cold/dead_letter/*` before starting a new benchmark replay. |
