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

## Decision 6: Irrigation Meter Support via Option A (Lake-Only Extras)
- **Date**: 2026-10-14
- **Context**: In BDG2 (1,636 buildings across 19 sites), all 37 irrigation meters reside exclusively at site `Panther`. Panther electricity loggers were offline from January through April 2016, so Panther buildings fail the strict $\ge 95\%$ completeness check on 2016 electricity. However, Panther irrigation meters were active and continuous throughout 2016 (19 buildings have $\ge 95\%$ valid irrigation hours with maximum gaps $\le 8$ hours, and 8 buildings maintain $\ge 95\%$ in both 2016 and 2017 with max gap $\le 6$ hours in 2016).
- **Decision**: Adopt **Option A**: keep the 150-building ML forecasting set strictly compliant with the $\ge 95\%$ electricity completeness rule across 16 sites, while including the 8 top Panther irrigation buildings (`config/lake_extras_irrigation_ids.txt`) as lake-only extras in Parquet lake partitions (`clean_long`) and DuckDB warehouse views. This brings the data lake to 17 sites (16 forecasting sites plus Panther; Cockatoo and Swan excluded) and 158 total lake buildings, yielding 5,694,410 raw non-null meter readings counted directly from the BDG2 CSV files (5,477,047 for forecasting buildings + 136,941 irrigation + secondary meters for the 8 extras). Kafka producer currently streams electricity only; irrigation remains in batch storage.
- **Trade-offs**:
  - *Pros*: Physical lake tables cover all 8 BDG2 meter types (satisfying multi-meter schema validation and warehouse queries) without corrupting or relaxing the time-series continuity requirements of the 150-building ML forecasting models.
  - *Cons*: Total buildings in the lake (158) exceeds the 150 forecasting building set; forecasting tables and baseline pipelines explicitly filter to the 150-building subset.

---

## Decision 7: Pre-filtering Building Columns Before Unpivot in Batch ETL
- **Date**: 2026-10-15
- **Context**: The real BDG2 dataset wide CSV files contain up to 1,579 columns (timestamp + 1,578 building columns in `electricity.csv`). Naively applying Spark's `stack(k, ...)` unpivot expression across all 1,578 columns creates an enormous Catalyst expression tree and forces Spark to process ~27.7 million unused cells (of which >25 million are discarded downstream).
- **Decision**: In `src/batch_etl.py`, load the target 158 building IDs from `config/ml_subset_150_ids.txt` and `config/lake_extras_irrigation_ids.txt` and project `df.select(["timestamp"] + target_cols)` *prior* to calling `stack(k, ...)`. For electricity, `k` drops from 1,578 down to 152 columns (a >90% reduction in unpivot expression complexity).
- **Trade-offs**:
  - *Pros*: Reduces batch ETL execution time from several minutes down to ~58 seconds; keeps peak driver memory below 1.5 GB; avoids Catalyst expression overflow.
  - *Cons*: Real ETL requires the configuration ID lists to be present; mock ETL continues to unpivot all columns when no target list is supplied.

---

## Decision 8: Git Remote Integration Workflow — Dev Branch Commits and Remote Merge by User
- **Date**: 2026-10-15
- **Context**: The development and production deployment lifecycle previously permitted local fast-forward merges into `main` after milestone approvals. To maintain strict isolation of the production `main` branch, ensure thorough remote review, and prevent local branch divergence, the workflow requires formal separation of privileges.
- **Decision**: The automated agent/tool commits and pushes strictly to the `dev` branch (`git push origin dev`). The tool must never merge `dev` into `main` locally, nor push to `main`. The user reviews changes on the remote repository and executes the merge of `dev` into `main` directly on the remote host (e.g., GitHub PR or merge button).
- **Trade-offs**:
  - *Pros*: Zero risk of accidental or unverified changes reaching `main`; human review gate before production promotion; clean remote audit trail.
  - *Cons*: Requires manual user action on the remote host to complete production release merges.
