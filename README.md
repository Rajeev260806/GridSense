# GridSense

Real-time building energy monitoring, forecasting, and anomaly analytics platform built on the Building Data Genome 2 (BDG2) dataset.

---

## Architecture Overview

GridSense combines a real-time streaming pipeline and an analytical lakehouse:
- **Streaming Pipeline**: Apache Kafka (topic `energy_readings`) → Apache Spark Structured Streaming (windowing, deduplication, anomaly detection) → Apache HBase (fast NoSQL storage).
- **Analytical Lakehouse**: PySpark Batch ETL → Partitioned Parquet Lake (`data/lake/`) → DuckDB (in-process SQL analytics) → Spark ML (energy demand forecasting).
- **Operations Dashboard**: Streamlit Mission Control UI visualizing live alerts and analytical trends.

---

## Pinned Technology Stack

- **Python**: 3.10 (managed via `uv` in `.venv`)
- **JDK**: Eclipse Temurin OpenJDK 11 (portable in `jdk11/`)
- **Hadoop**: Apache Hadoop 3.3.6 winutils (portable in `hadoop/bin/`)
- **Apache Spark**: 3.5.0 (`spark-sql-kafka-0-10_2.12:3.5.0`)
- **Apache Kafka**: 3.7.0 (KRaft single broker, port `9092`)
- **Apache HBase**: 2.1 (Standalone in Docker, Thrift port `9090`, Web UI port `16010`)
- **DuckDB**: 0.9.2
- **Streamlit**: 1.29.0

---

## Documentation

Full project documentation is maintained in the [`docs/`](docs/) directory:
- [**PROGRESS.md**](docs/PROGRESS.md) — Master log of implementation status across all phases.
- [**CHANGELOG.md**](docs/CHANGELOG.md) — Chronological log of changes per commit.
- [**ARCHITECTURE.md**](docs/ARCHITECTURE.md) — Detailed system architecture, data flows, and schemas.
- [**SETUP.md**](docs/SETUP.md) — Complete Windows setup guide from scratch.
- [**DECISIONS.md**](docs/DECISIONS.md) — Architectural and design decision records.
- [**TROUBLESHOOTING.md**](docs/TROUBLESHOOTING.md) — Known issues, root causes, and fixes.
- [**Phase 0 Setup**](docs/phases/phase-0-setup.md) — Machine setup and smoke verification report.
- [**Phase 1 Contract**](docs/phases/phase-1-contract.md) — Data profiling and interface contracts.
- [**CONTRACT.md**](CONTRACT.md) — Authoritative schema definitions and row key designs.
- [**AGENT_RULES.md**](AGENT_RULES.md) — Mandatory development workflow and governance rules.

---

## Quick Start

1. Set up your Python 3.10 virtual environment:
   ```powershell
   uv venv --python 3.10 .venv
   uv pip install -r requirements.txt --python .venv\Scripts\python.exe
   ```
2. Start Kafka and HBase:
   ```powershell
   docker-compose up -d
   ```
3. Run smoke verification tests:
   ```powershell
   .\.venv\Scripts\python.exe tests/smoke_tests.py
   ```
4. Launch the dashboard:
   ```powershell
   .\.venv\Scripts\streamlit.exe run src/dashboard.py
   ```
   Open [http://localhost:8501](http://localhost:8501) in your browser.
