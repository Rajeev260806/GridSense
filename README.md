# GridSense

**Real-Time Energy Lakehouse, Streaming Analytics & Machine Learning Platform**  
*Department of Applied Mathematics and Computational Sciences · Big Data and Modern Databases*

---

## Overview

**GridSense** is an enterprise-scale big data engineering and real-time streaming platform built on the **Building Data Genome 2 (BDG2)** energy dataset. It acts like an air traffic control center for commercial power grids: ingesting multivariate smart meter telemetry through Apache Kafka, processing live events with PySpark Structured Streaming, persisting fast operational metrics to Apache HBase, managing an analytical Parquet lakehouse via DuckDB, forecasting electricity demand with PySpark ML, and serving mission-critical insights through an interactive Streamlit operations console.

- **Data Lakehouse Scope**: 158 buildings across 17 sites and 8 meter streams (`electricity`, `chilledwater`, `steam`, `hotwater`, `gas`, `water`, `solar`, `irrigation`), comprising exactly **5,694,410 clean partitioned Parquet rows**.
- **150 ML Forecasting Fleet**: 150 commercial and educational facilities audited for $\ge 95\%$ completeness in 2016 electricity data with a site balancing cap ($\le 22$ buildings per site).
- **Option A Irrigation Extras**: 8 Panther buildings with continuous irrigation data across 2016 and 2017 ($136,941$ rows).
- **Streaming Engine**: Apache Kafka (topic `energy_readings`) $\to$ PySpark Structured Streaming (watermarked deduplication, 6h sliding windows, real-time stream-static z-score anomaly detection) $\to$ Apache HBase (`meter_daily`, `site_window_metrics`, `alerts`).
- **Benchmark Performance**: Replayed full calendar year 2017 ($1,218,383$ events) through Kafka at **7,330.9 events/sec** and Spark Structured Streaming at **4,230.5 events/sec** with 100% integer storage reconciliation.

---

## 📚 Complete Project Guide

A comprehensive, beginner-friendly guide covering every aspect of the project is available in the [`docs/guide/`](docs/guide/) directory:

| Guide | Description |
| :--- | :--- |
| [**00: Start Here**](docs/guide/00_START_HERE.md) | Plain-English introduction, real-world hospital/control tower analogy, ASCII architecture, and glossary. |
| [**01: The Dataset**](docs/guide/01_DATASET.md) | BDG2 origins, file schemas, 150-building selection, audits, and August-Roche-Magnus humidity derivation. |
| [**02: Technology Stack**](docs/guide/02_TECH_STACK.md) | Detailed breakdown of Kafka, Spark, HBase, DuckDB, Parquet, and Docker, with reverse-timestamp row keys explained step-by-step. |
| [**03: Project Phases**](docs/guide/03_PHASES.md) | Chronological development log across Phases 0 through 6, detailing goals, files created, tests, and results. |
| [**04: Features & Models**](docs/guide/04_FEATURES_AND_MODELS.md) | Feature engineering, anti-leakage rules, score tables, and honest caveats (why persistence beat ML). |
| [**05: Results & Statistics**](docs/guide/05_RESULTS_AND_STATS.md) | Empirical results: ETL counts, 8 Spark SQL queries, RDD totals, anomaly rates, and streaming benchmarks. |
| [**06: Difficulties & Solutions**](docs/guide/06_DIFFICULTIES.md) | Honest retrospective of 10 major technical hurdles and how each was solved. |
| [**07: How to Run**](docs/guide/07_HOW_TO_RUN.md) | Step-by-step operator's manual: exact commands, expected outputs, runtimes, and troubleshooting. |
| [**08: Viva & Interview Questions**](docs/guide/08_VIVA_QUESTIONS.md) | 25 curated viva and interview questions with crisp, technical answers. |

---

## Quick Start (3 Steps)

1. **Start Infrastructure Containers**:
   ```powershell
   docker-compose up -d
   ```
2. **Run Automated Regression Verification**:
   ```powershell
   .\.venv\Scripts\python.exe tests/test_real_lake.py
   .\.venv\Scripts\python.exe tests/test_anomaly_detector.py
   .\.venv\Scripts\python.exe tests/smoke_tests.py
   .\.venv\Scripts\python.exe tests/test_phase3_member_a.py
   ```
3. **Launch Mission Control Dashboard**:
   ```powershell
   .\.venv\Scripts\streamlit.exe run src/dashboard.py
   ```
   Open your browser to `http://localhost:8501`.

For the complete execution sequence from raw dataset downloading to full-year streaming replay, see [**docs/guide/07_HOW_TO_RUN.md**](docs/guide/07_HOW_TO_RUN.md).

---

## Core Documentation & Governance

- [**docs/PROGRESS.md**](docs/PROGRESS.md) — Master implementation checklist and verification log.
- [**docs/COMPLIANCE.md**](docs/COMPLIANCE.md) — Detailed syllabus and lab package compliance matrix.
- [**docs/CHANGELOG.md**](docs/CHANGELOG.md) — Chronological commit and release history.
- [**docs/DECISIONS.md**](docs/DECISIONS.md) — Architectural Decision Records (ADRs 1–8).
- [**CONTRACT.md**](CONTRACT.md) — Authoritative schema definitions, units, and HBase row keys.
- [**AGENT_RULES.md**](AGENT_RULES.md) — Repository workflow and development rules.
