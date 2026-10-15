# GridSense: Phase-by-Phase Working Plan

Real-time building energy monitoring, forecasting and anomaly analytics (BDG2 · Kafka · Spark · HBase · DuckDB · Streamlit).
Team of two. **A = Data and Analytics**, **B = Streaming and Serving**.

How to use this file: work one phase at a time. Tick the boxes, and do not start a phase until the previous phase's "Done when" line is true. Section references (§) point to the v2 proposal.

---

## Overview

| Phase | Name | Size | Owner(s) | Done when |
|---|---|---|---|---|
| P0 | Environment and smoke tests | M | A + B | All 8 smoke tests pass (1-3, 5, 7 synchronous; 4 & 6 via streaming tests; 8 via app) |
| P1 | Data profiling and interface contract | S | A + B | CONTRACT.md agreed by both |
| P2 | Parallel build: lake and streaming skeleton | M | A, B | Lake written; 100 events reach HBase |
| P3 | Core pipelines | M | A, B | Live window rows appear in HBase |
| P4 | Intelligence: ML, anomalies, live dashboard | L | A, B | Metrics table exists; alerts appear |
| P5 | Integration and verification | M | A + B | verification_report filled |
| P6 | Finish: dashboard, report, rehearsal | M | A + B | Dry run completed in time limit |

**Never cut:** Kafka → Spark → HBase, RDD notebook, Spark SQL, one ML model, verification report.
**Cut order if short on time:** dashboard polish → forest tuning → threshold sweep.

---

## P0: Environment and Smoke Tests (A + B)

**Goal:** a pinned, working stack on both machines before any project logic.

### Tasks
- [x] Pin versions and write them to `README.md`: Python 3.10/3.11, JDK 11, Spark 3.5.x (same everywhere), Kafka 3.x (KRaft, single broker), HBase 2.5.x/2.6.x standalone, happybase, DuckDB, Streamlit, pandas, pyarrow, plotly, kafka-python or confluent-kafka
- [x] Choose runtime (Linux, WSL2 or Docker); confirm RAM (16 GB comfortable, 8 GB tight)
- [x] Create the repo with the folder layout from Appendix B
- [x] Confirm Spark Kafka package `spark-sql-kafka-0-10_2.12` matches your exact Spark version

### Smoke tests (Appendix A)
| # | Test | Passes when | Done |
|---|---|---|---|
| 1 | Clone BDG2, list files | 8 raw meter files, weather, metadata present; sizes noted (~365 MB total) | [x] |
| 2 | Spark reads one wide meter CSV | Row count = 17,544 | [x] |
| 3 | Kafka: start broker, create topic, produce/consume 10 msgs | Ordered per key | [x] |
| 4 | Spark `readStream` from Kafka to console | Messages appear (covered in `src/streaming_skeleton.py` & streaming suites) | [x] |
| 5 | HBase standalone + Thrift; happybase create/put/get | Row read back | [x] |
| 6 | `foreachBatch` writes 100 rows to HBase via happybase | Rows visible in HBase shell (covered in `tests/test_stream_to_hbase.py` & V5-V7) | [x] |
| 7 | DuckDB reads a Spark-written Parquet | Query returns rows | [x] |
| 8 | Streamlit page reads one HBase row and one DuckDB row | Both displayed (covered in `tests/app.py` and `src/dashboard.py`) | [x] |

**Done when:** all 8 pass. Note: in `tests/smoke_tests.py`, streaming tests 4 and 6 are skipped to avoid blocking the synchronous test runner; they are fully validated via `src/streaming_skeleton.py`, `tests/test_stream_to_hbase.py`, and `tests/test_phase3_member_b.py`. Test 8 is verified via `tests/app.py` and `src/dashboard.py`.

---

## P1: Data Profiling and Interface Contract (A + B)

**Goal:** understand the real data and agree on every interface so neither member blocks the other.

### Tasks
- [x] Profile all files: rows, columns, NaN %, min/max, negative and zero counts; metadata missingness per column
- [x] Pick the **dev slice** (one site, a few buildings, a few months of electricity)
- [x] Pick the **ML subset** (150 buildings from 16 sites, site cap ≤ 22, fixed seed 42, audited for ≥95% valid 2016 electricity hours [≥8,345/8,784 hrs]; plus 8 Panther irrigation buildings as lake-only extras, bringing the data lake to 17 sites and 158 buildings out of the 19 BDG2 sites)
- [x] Decide producer defaults: replay window (7 days), tick seconds (2), fault and anomaly injection rates
- [x] Write **CONTRACT.md** covering:
  - [x] Lake schemas (`clean_long`, `weather_clean`, `metadata_clean`, `agg_*`, `baseline_how`, `features_electricity`, `predictions`)
  - [x] Kafka event JSON schema (event_id = `meter_type|building_id|ts`)
  - [x] HBase tables and row keys: `meter_daily`, `site_window_metrics`, `alerts` (families, `rev(t)` rule)
  - [x] `baseline_how` and `predictions` schemas
  - [x] Folder layout and the hour-of-week formula `(dayofweek − 1) * 24 + hour`
- [x] Hand-make a tiny Parquet slice that follows the contract (B uses it in P2)

**Done when:** both members sign off on CONTRACT.md and the tiny slice exists.

---

## P2: Parallel Build: Lake and Streaming Skeleton

### Member A: Batch ETL to Parquet (§10)
- [x] E1 Profile → save `quality_report`
- [x] E2 Unpivot each wide file (chunks of ~200 columns + `unionByName` if slow); add `meter_type`, `unit`
- [x] E3 Standardise (names, types, timestamps, NaN → null, time features, `rel_humidity`)
- [x] E4 Validate (§10.2 rules); write rejects with a reason
- [x] E5 Missing values (no zero-fill; weather forward-fill ≤ 3 h with flags)
- [x] E6 Deduplicate on `building_id + meter_type + ts`
- [x] E7 Integrate: site from metadata, weather on `site_id + ts`
- [x] E8 `sortWithinPartitions`, write Parquet partitioned by `meter_type, year, month`
- [x] Test on the dev slice first, then all 8 files

### Member B: Kafka, producer prototype, HBase
- [x] Create topic `energy_readings` (3 partitions, key = `building_id`)
- [x] Producer prototype reading the tiny Parquet slice: tick logic, deterministic event_id
- [x] Create HBase tables (`meter_daily` with families h and a; `site_window_metrics` family w; `alerts` family a)
- [x] happybase writer helpers (put, batch, read helpers)
- [x] Idempotent key builders (`rev(t)` = 9999999999999 − epoch_ms, zero-padded to 13)

**Done when:** A: lake written for all meter types. B: 100 events travel producer → Kafka → HBase.

---

## P3: Core Pipelines

### Member A: Warehouse, SQL, RDD
- [x] E9 Aggregates: `agg_building_daily`, `agg_site_hourly`, `baseline_how` (2016 only)
- [x] E10 Load DuckDB: views over Parquet, `dim_building`, `dim_site`, aggregate tables, `quality_report`
- [x] **RDD notebook** (§13.1): textFile, filter, map, flatMap, reduceByKey, aggregateByKey, sortBy/takeOrdered, distinct, join, broadcast, accumulator, cache, `toDebugString`, Spark UI DAG
- [x] **8 Spark SQL analyses** (§13.2); rerun #1 in DuckDB and confirm match
- [x] Verification checks V1–V4 (script them)

### Member B: Streaming Q1 and Q2
- [x] Switch producer to read the real lake (electricity, 2017, chronological)
- [x] Add fault injection (corrupt JSON, null, negative, unknown meter, missing building, duplicates), seeded
- [x] **Q1:** parse with explicit schema, split valid/invalid, `dropDuplicates(event_id)` with watermark (2 h) → cold storage (`data/cold/events/`), dead-letter folder, HBase `meter_daily`
- [x] **Q2:** 6 h window / 1 h slide by `site_id, meter_type`; avg, max, sum, count; output mode `update` → HBase `site_window_metrics`
- [x] Own checkpoint folder per query; `maxOffsetsPerTrigger`, `trigger(processingTime="5 seconds")`

**Done when:** live window rows appear in HBase during a replay; SQL notebooks and RDD notebook run clean.

---

## P4: Intelligence: ML, Anomalies, Live Dashboard

### Member A: Forecasting (§12.1)
- [ ] Build `features_electricity` on the **full hourly grid** before dropping nulls (leakage rule)
- [ ] Features: lags t−1, t−24, t−168, mean(t−1…t−24); hour, dow, month, weekend; air temp, dew point; usage type (indexed), sqm, building mean from Jan–Oct 2016 only
- [ ] Do **not** use `building_id` as a feature
- [ ] Split: Jan–Oct 2016 train, Nov–Dec 2016 validation, 2017 test
- [ ] Pipeline: Imputer → StringIndexer (`handleInvalid="keep"`) → VectorAssembler → model
- [ ] Train Linear Regression and Random Forest; small manual grid on validation
- [ ] Baselines: persistence (t−1) and same hour yesterday (t−24)
- [ ] Metrics: MAE, RMSE, R², CV(RMSE); overall, by month, by usage type; feature importance
- [ ] Save `predictions` (incl. replay week) and `ml_metrics` to DuckDB

### Member B: Anomalies and live page (§12.2)
- [ ] Add anomaly injection to producer (×3–×6 or zero); write `ground_truth.jsonl`
- [ ] **Q3:** stream-static join with `baseline_how`; z-score; threshold (start at 3); skip small groups; std floor
- [ ] Output to HBase `alerts` and `meter_daily:a`, `logs/alerts.log`, `alerts_history` Parquet
- [ ] Streamlit **Live page** from HBase: latest window metrics per site, events processed, latest 20 alerts with banner, building day view (24 cells, flagged hours highlighted) using `st.fragment(run_every=...)`

**Done when:** metrics table exists with baselines; injected anomalies raise alerts visible in HBase, the log and the dashboard.

---

## P5: Integration and Verification (A + B)

**Goal:** one full replay, everything measured.

### Tasks
- [ ] Full replay end to end (plus one max-speed run to record throughput)
- [ ] Score alerts against `ground_truth.jsonl`: precision, recall, F1 by injection type and threshold sweep (V8)
- [ ] Run and store all checks in `verification_report`:

| # | Check | Owner | Done |
|---|---|---|---|
| V1 | Sum per meter type: wide source vs long Parquet | A | [ ] |
| V2 | Building count per meter type vs wide column count | A | [ ] |
| V3 | 17,544 timestamps per meter before dropping nulls | A | [ ] |
| V4 | Same aggregate in Spark SQL and DuckDB | A | [ ] |
| V5 | Produced = valid + invalid + duplicates dropped | B | [ ] |
| V6 | 200 random HBase cells vs Parquet all equal | B | [ ] |
| V7 | Micro-batch rerun / restart leaves HBase counts unchanged | B | [ ] |
| V8 | Detector vs ground truth (P/R/F1 reported) | B | [ ] |
| V9 | Model vs both baselines on 2017 (reported honestly) | A | [ ] |

- [ ] Failure tests: stop/restart Spark job (resumes from checkpoint), re-run a micro-batch, stop Thrift for a minute, send corrupt events, stop producer mid-replay
- [ ] Cross-review: each member reviews the other's code once

**Done when:** `verification_report` is filled and all failure tests behave as expected.

---

## P6: Finish: Dashboard, Report, Rehearsal (A + B)

### Dashboard (remaining pages)
- [ ] **History** (DuckDB): top buildings, daily/hourly trends, meter-type mix, temp vs consumption by site, weekday vs weekend
- [ ] **Forecast** (DuckDB): actual vs predicted per building, metrics incl. baselines, feature importance
- [ ] **Data quality** (DuckDB): ETL rows read/rejected/filled, stream valid/invalid counts, verification pass/fail

### Report
- [ ] Problem, architecture slide next to the reference diagram, compliance matrix (§4)
- [ ] Data scale from **your own** profiling counts
- [ ] Source-to-target mapping, quality report, verification report
- [ ] ML and anomaly results, stated honestly
- [ ] Limitations (§19): replay not live, local mode, site-local timestamps, injected anomalies, subset ML, HBase holds replay window only, sketches were untested
- [ ] Cite BDG2 paper; check repo LICENSE

### Rehearsal
- [ ] Follow the 12-step demo script (§18) with a timer
- [ ] Record a backup run; save screenshots (Spark UI, HBase shell, dashboard)
- [ ] Both members can explain every component

**Done when:** a dry run completes within the time limit and the backup recording exists.

---

## Stretch Goals (only after P5)
- Two-worker Spark standalone cluster
- Cleaned vs raw comparison
- Chilled-water forecasting
- Building clustering
- Second Kafka topic for weather

## Risk Quick Reference
| Risk | Fallback |
|---|---|
| Thrift/happybase won't connect | Keep default transport/protocol; batch-load aggregates into HBase |
| Spark–Kafka package mismatch | Match package to exact Spark version |
| Memory pressure | Use subset, low `shuffle.partitions`, cap `maxOffsetsPerTrigger`, close other apps |
| Slow unpivot | Chunk columns and union |
| Slow ML | Fewer buildings/trees, shallower depth |
| Live demo fails | Recorded run and screenshots |
