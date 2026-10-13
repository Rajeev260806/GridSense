# GridSense Troubleshooting & Known Issues Log

This document records errors, root causes, and resolutions encountered during the setup and execution of GridSense.

---

## 1. PowerShell `Invoke-WebRequest` Hangs During JDK Download
- **Symptom**: Running `Invoke-WebRequest` in PowerShell 5.1 hangs indefinitely without downloading.
- **Root Cause**: PowerShell 5.1 attempts to initialize the Internet Explorer COM object and DOM rendering engine unless `-UseBasicParsing` is specified, hanging in non-interactive sessions.
- **Fix**: Use Windows native `curl.exe -L` which executes asynchronously and downloads reliably in seconds:
  ```powershell
  curl.exe -L -o jdk11.zip "<url>"
  ```

---

## 2. PySpark Python Worker Connection Timeout (`SocketTimeoutException`)
- **Symptom**: During Spark operations (`df.count()` or Parquet write), Spark throws:
  ```
  Python worker failed to connect back.
  Caused by: java.net.SocketTimeoutException: Accept timed out
  ```
  Log displays:
  ```
  Python was not found; run without arguments to install from the Microsoft Store...
  ```
- **Root Cause**: On Windows 10/11, if `PYSPARK_PYTHON` is unset, Spark invokes `python.exe`. Windows app execution aliases intercept this and try to launch the Microsoft Store stub instead of the active `.venv\Scripts\python.exe`.
- **Fix**: Explicitly configure `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` in Python scripts or environment variables:
  ```python
  import os, sys
  os.environ["PYSPARK_PYTHON"] = sys.executable
  os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
  ```

---

## 3. HappyBase `ModuleNotFoundError: No module named 'pkg_resources'`
- **Symptom**: Running `smoke_tests.py` fails on HBase test with:
  ```
  FAIL Fail: HBase error - No module named 'pkg_resources'
  ```
- **Root Cause**: `happybase` imports `pkg_resources` internally. In modern setuptools versions (>= 70), `pkg_resources` was removed. Furthermore, `uv` creates clean virtual environments without legacy setuptools.
- **Fix**: Pin `setuptools<70` in `requirements.txt`:
  ```powershell
  uv pip install "setuptools<70" --python .venv\Scripts\python.exe
  ```

---

## 4. DuckDB Directory Parquet Scanning Syntax
- **Symptom**: DuckDB query in `smoke_tests.py` and `app.py` fails with:
  ```
  IO Error: No files found that match the pattern "data/raw/dummy.parquet"
  ```
- **Root Cause**: Spark writes Parquet files as directories containing multiple chunk files (`part-00000-....parquet`, `_SUCCESS`). In DuckDB 0.9.2, pointing directly to the folder path without a glob wildcard causes a file-not-found error.
- **Fix**: Query using the glob pattern:
  ```sql
  SELECT count(*) FROM 'data/raw/dummy.parquet/*.parquet'
  ```

---

## 5. Docker Desktop Daemon Not Running
- **Symptom**: `docker-compose up` returns:
  ```
  failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine
  ```
- **Root Cause**: The Docker Desktop application was installed but the background daemon engine was stopped.
- **Fix**: Launch Docker Desktop (`C:\Program Files\Docker\Docker\Docker Desktop.exe`) and wait until the whale icon in the Windows taskbar shows "Engine running" before executing `docker-compose`.
