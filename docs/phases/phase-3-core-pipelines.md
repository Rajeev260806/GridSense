# Phase 3: Core Pipelines (Warehouse, SQL, RDD & Streaming Q1/Q2)

**Phase Goal:** Implement analytical warehouse foundations and production-grade streaming pipelines:
- **Member A**: Precompute aggregate tables (`agg_building_daily`, `agg_site_hourly`, and 2016-only `baseline_how`), load DuckDB warehouse views, develop the PySpark RDD script covering all 14 required primitives, and execute 8 Spark SQL analyses cross-verified with DuckDB.
- **Member B**: Upgrade streaming producer with seeded fault injection reading from 2017 lake readings, build Query 1 (Q1: schema enforcement, watermarked deduplication, dead-letter & cold storage routing), and build Query 2 (Q2: 6h window / 1h slide streaming aggregations into HBase `site_window_metrics`).

**Owner(s):** Member A + Member B  
**Status:** In Progress (Started 2026-10-13)

---

## 1. Scope & Task Breakdown

### Member A: Warehouse, SQL, and RDD Pipelines
- [ ] **E9 Aggregates**:
  - `agg_building_daily`: Daily sum, avg, max, min, count per building & meter type.
  - `agg_site_hourly`: Hourly aggregate demand per site & meter type (joining metadata).
  - `baseline_how`: Hour-of-week historical baseline (mean and stddev for hours 0 to 167) filtered strictly to **2016 only** (zero 2017 leakage).
- [ ] **E10 DuckDB Warehouse**:
  - Views over Parquet data lake: `clean_long`, `agg_building_daily`, `agg_site_hourly`, `baseline_how`, `weather_clean`, `metadata_clean`, and `quality_report`.
  - Analytical dimension views: `dim_building`, `dim_site`.
- [ ] **RDD Pipeline (`src/rdd_pipeline.py`)**:
  - Transformations: `map`, `filter`, `flatMap`, `reduceByKey`, `aggregateByKey`, `sortBy`, `distinct`, `join`, `broadcast`.
  - Actions: `count`, `collect`, `take`, `reduce`, `takeOrdered`.
  - Features: Spark accumulator, caching, RDD lineage execution (`toDebugString`).
- [ ] **8 Spark SQL Analyses (`src/spark_sql_analyses.py`)**:
  - 8 core queries answering business and engineering questions on peak loads, weather correlations, energy intensity, and weekend vs. weekday profiles.
  - Verification check: Rerun query #1 in DuckDB to confirm exact match.
- [ ] **Verification Checks V1–V4 (`tests/test_phase3_member_a.py`)**:
  - V1: Sum per meter type (raw vs Parquet lake).
  - V2: Building count per meter type.
  - V3: Timestamp count before dropping nulls.
  - V4: Cross-engine consistency between Spark SQL and DuckDB.

### Member B: Streaming Q1 & Q2 Pipelines
- [ ] **Producer Upgrade (`src/producer_phase3.py`)**:
  - Chronological replay reading electricity readings from 2017 data lake.
  - Seeded fault injection (1% corrupt JSON, negative readings, missing timestamps, nulls, simulated duplicates).
- [ ] **Streaming Query 1 (Q1 — Cleansing, Deduplication & Cold Storage)**:
  - Explicit schema parsing.
  - Watermarked deduplication on `event_id` with 2-hour watermark.
  - Valid stream routed to cold storage (`data/cold/events/`) and HBase `meter_daily`.
  - Invalid / rejected stream routed to dead-letter folder (`data/cold/dead_letter/`).
- [ ] **Streaming Query 2 (Q2 — Sliding Window Metrics)**:
  - 6-hour window / 1-hour slide grouped by `site_id`, `meter_type`.
  - Computes `avg`, `max`, `sum`, `count`.
  - Output mode `update` written directly to HBase `site_window_metrics`.
- [ ] **Verification Checks V5–V7 (`tests/test_phase3_member_b.py`)**:
  - Verify produced = valid + invalid + duplicates dropped.
  - Verify live sliding window rows in HBase `site_window_metrics`.

---

## 2. Done When Criteria
1. Live sliding window rows appear in HBase `site_window_metrics` during replay.
2. Spark SQL analyses and RDD pipeline run cleanly with zero errors.
3. Cross-engine check between Spark SQL and DuckDB produces identical results.
