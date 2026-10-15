# GridSense: Local Machine Setup Guide (Windows)

This guide provides step-by-step instructions to set up the GridSense development environment on a Windows machine from scratch.

---

## 1. Prerequisites

Before starting, ensure you have:
1. **Windows 10/11** (64-bit).
2. **Git**: Installed and available in PATH.
3. **Docker Desktop**: Installed and running (configured with Linux containers).
4. **`uv` Package Manager**: Fast Python package manager ([install via Astral](https://docs.astral.sh/uv/getting-started/installation/)).

---

## 2. Step-by-Step Setup Instructions

### Step 2.1: Clone the Repository & Check Out `dev`
```powershell
git clone <repo-url> GridSense
cd GridSense
git checkout dev
```

### Step 2.2: Set Up Python 3.10 Environment
PySpark 3.5.0 requires Python 3.10 or 3.11 (Python 3.13 is incompatible). Use `uv` to automatically download CPython 3.10 and create the virtual environment:
```powershell
# Create Python 3.10 virtual environment
uv venv --python 3.10 .venv

# Install pinned dependencies
uv pip install -r requirements.txt --python .venv\Scripts\python.exe
```

### Step 2.3: Set Up Local Portable Java (OpenJDK 11)
Apache Spark requires Java JDK 11. To avoid requiring system administrator rights or polluting global PATH:
```powershell
# Download Eclipse Temurin OpenJDK 11
curl.exe -L -o jdk11.zip "https://github.com/adoptium/temurin11-binaries/releases/download/jdk-11.0.32.1%2B1/OpenJDK11U-jdk_x64_windows_hotspot_11.0.32.1_1.zip"

# Extract to jdk11
tar.exe -xf jdk11.zip
cmd.exe /c "ren jdk-11.0.32.1+1 jdk11"
del jdk11.zip

# Set User Environment Variable
[System.Environment]::SetEnvironmentVariable('JAVA_HOME', (Resolve-Path '.\jdk11').Path, 'User')
```

### Step 2.4: Set Up Hadoop Windows Binaries (`winutils`)
Apache Spark relies on Hadoop native filesystem operations, which fail on native Windows without `winutils.exe` and `hadoop.dll`:
```powershell
# Create bin directory
New-Item -ItemType Directory -Force hadoop\bin

# Download Hadoop 3.3.6 winutils binaries
curl.exe -s -L -o hadoop\bin\winutils.exe "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/winutils.exe"
curl.exe -s -L -o hadoop\bin\hadoop.dll "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/hadoop.dll"

# Set User Environment Variable
[System.Environment]::SetEnvironmentVariable('HADOOP_HOME', (Resolve-Path '.\hadoop').Path, 'User')
```

### Step 2.5: Start Container Services (Kafka & HBase)
Ensure Docker Desktop is running, then execute:
```powershell
docker-compose up -d
```
Verify containers are running:
```powershell
docker ps
```
You should see:
- `apache/kafka:3.7.0` listening on `localhost:9092`.
- `harisekhon/hbase:2.1` listening on `localhost:9090` (Thrift), `16010` (Web UI), and `2181` (Zookeeper).

### Step 2.6: Generate Mock Data & Dev Slice
Generate the synthetic datasets for local development (avoids waiting for the ~365 MB real dataset download):
```powershell
# Generate 8 raw meter CSVs in data/raw/
.\.venv\Scripts\python.exe tests/generate_mock_data.py

# Generate Phase 1 dev slice in data/dev/tiny_slice.parquet
.\.venv\Scripts\python.exe src/phase1_setup.py
```

### Step 2.7: Run Smoke Verification Tests
Verify the complete end-to-end stack:
```powershell
.\.venv\Scripts\python.exe tests/smoke_tests.py
```
Expected output:
```
--- Running P0 Smoke Tests ---
Test 1: Clone BDG2, list files -> SUCCESS Pass
Test 2: Spark reads one wide meter CSV -> SUCCESS Pass (Row count = 17,544)
Test 3: Kafka produce/consume 10 msgs -> SUCCESS Pass
Test 4: Spark readStream (SKIPPED in sync runner; covered in src/streaming_skeleton.py)
Test 5: HBase standalone + Thrift -> SUCCESS Pass
Test 6: foreachBatch writes 100 rows to HBase (SKIPPED in sync runner; covered in tests/test_stream_to_hbase.py & tests/test_phase3_member_b.py)
Test 7: DuckDB reads Parquet -> SUCCESS Pass
Test 8: Streamlit page -> Run streamlit run tests/app.py
```

### Step 2.8: Launch Mission Control Dashboard
Start the Streamlit dashboard:
```powershell
.\.venv\Scripts\streamlit.exe run src/dashboard.py
```
Open your browser at **`http://localhost:8501`**.
HBase Master Console is accessible at **`http://localhost:16010`**.
