# GridSense: Architecture & Design Decisions Log

This document records the architectural, technical, and algorithmic decisions made in GridSense, including the rationale, alternatives considered, and trade-offs.

---

## Decision 1: Portable JDK 11 and Winutils in Repo Root vs. Global System Installation
- **Date**: 2026-10-12
- **Context**: PySpark on Windows requires Java JDK 11 and Hadoop `winutils.exe` with `hadoop.dll`. The host system did not have Java in its PATH, and installing global packages via MSI installers often requires administrator elevation.
- **Decision**: Download portable Eclipse Temurin OpenJDK 11 (`jdk11/`) and Hadoop 3.3.6 binaries (`hadoop/bin/`) directly within the workspace, covered by `.gitignore`. Configure `JAVA_HOME` and `HADOOP_HOME` dynamically in scripts.
- **Trade-offs**:
  - *Pros*: Completely self-contained; zero system pollution; works without administrator rights.
  - *Cons*: Consumes ~300 MB of local workspace disk space.

---

## Decision 2: Python 3.10 Managed via `uv` vs. Upgrading PySpark to Python 3.13
- **Date**: 2026-10-12
- **Context**: The host machine had Python 3.13 installed globally. PySpark 3.5.0 and older DuckDB builds (0.9.2) fail to compile or throw runtime errors on Python 3.13.
- **Decision**: Use `uv` to automatically fetch and manage a dedicated CPython 3.10.20 binary and virtual environment (`.venv`).
- **Trade-offs**:
  - *Pros*: Guaranteed compatibility with Spark 3.5.0; isolated package environment.
  - *Cons*: Requires running scripts through `.\.venv\Scripts\python.exe`.

---

## Decision 3: KRaft-mode Kafka over ZooKeeper-based Kafka
- **Date**: 2026-10-12
- **Context**: Kafka historically required a separate Apache ZooKeeper quorum, increasing local container overhead and startup complexity.
- **Decision**: Use `apache/kafka:3.7.0` configured in KRaft (Kafka Raft Metadata) mode as a combined broker and controller on port 9092.
- **Trade-offs**:
  - *Pros*: Single container; starts in < 3 seconds; reduced memory footprint.
  - *Cons*: Single-broker setup (sufficient for development, not HA production).

---

## Decision 4: Reverse-Timestamp Row Keys for HBase `alerts` Table
- **Date**: 2026-10-12
- **Context**: The `alerts` table stores anomaly alerts that need to be read primarily in newest-first order by the Streamlit live dashboard.
- **Decision**: Structure row keys as `rev(t)|building_id`, where `rev(t) = 9999999999999 - epoch_ms` (zero-padded to 13 digits).
- **Trade-offs**:
  - *Pros*: Standard forward range scans in HBase naturally retrieve the newest alerts first without client-side sorting.
  - *Cons*: Requires row key formatting utility functions when writing and reading.

---

## Decision 5: Synthetic Mock Data Generator for Dev & Test Loops
- **Date**: 2026-10-12
- **Context**: The real BDG2 dataset files total ~365 MB in Git LFS (across all 8 meter types, weather, and 1,636 buildings). While raw files are already hourly-aligned across 2016–2017, the cleaned files add anomaly-detection outlier removal, removal of zero streaks over 24 hours, and removal of zero electricity readings. (Note: The ASHRAE GEPIII competition used the separate `data/meters/kaggle/` folder rather than the cleaned meter files).
- **Decision**: Create `tests/generate_mock_data.py` and `src/phase1_setup.py` producing 17,544 rows (2 full years of hourly timestamps) across 2 buildings.
- **Trade-offs**:
  - *Pros*: Instant smoke tests and reproducible local integration without multi-gigabyte downloads.
  - *Cons*: Statistical distributions are random; full ML evaluation will require the real dataset in later phases.
