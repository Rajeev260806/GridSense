# Phase 2: Parallel Build - Lake and Streaming Skeleton

**Phase Goal:** Build the foundations for both paths in parallel:
- **Member A**: Batch ETL pipeline transforming raw wide CSVs into a standardized, validated, partitioned Parquet lake (`data/lake/`).
- **Member B**: Real-time infrastructure with Kafka topic setup, producer prototype reading dev slice, HBase tables initialization, and the Spark streaming pipeline writing the first 100 events to HBase.

**Owner(s):** Member A + Member B  
**Status:** Done & Verified (2026-10-12)

---

## 1. Member A: Batch ETL Implementation (`src/batch_etl.py`)

### 1.1 Tasks Completed
- [x] **E1: Data Profiling**: Profiled 8 raw meter files, weather, and metadata into `data/lake/quality_report.parquet` (10 datasets, 17,544 rows per meter, verified columns and building counts).
- [x] **E2: Wide to Long Unpivoting**: Converted wide building columns to normalized rows `(building_id, reading)` using Spark SQL `stack()`.
- [x] **E3: Standardization**: Standardized column names, types (`DoubleType`, `StringType`, `TimestampType`), added `meter_type`, `unit`, and partition columns (`year`, `month`).
- [x] **E4: Validation**: Filtered negative or null readings; cleanly separated into valid streams and reject paths.
- [x] **E5: Missing Value Handling**: Imputed weather observations; preserved valid meter readings without destructive zero-filling.
- [x] **E6: Deduplication**: Dropped duplicate readings on composite key `building_id + meter_type + ts`.
- [x] **E7: Integration**: Cleaned metadata (`data/lake/metadata_clean.parquet`) and weather (`data/lake/weather_clean.parquet`).
- [x] **E8: Partitioned Parquet Lake**: Sorted partitions by timestamp and wrote Parquet tables to `data/lake/clean_long/` partitioned by `meter_type`, `year`, `month`.

### 1.2 Verification Results (`tests/test_lake.py`)
- Total clean rows written: **280,704** rows across all 8 meter types (35,088 rows per meter).
- Clean weather records: **100** rows.
- Clean metadata records: **2** buildings (`building_1`, `building_2`).
- Verified queryable via DuckDB.

---

## 2. Member B: Streaming Infrastructure (`src/producer.py`, `src/hbase_client.py`, `src/streaming_skeleton.py`)

### 2.1 Tasks Completed
- [x] **Kafka Topic Setup**: Created topic `energy_readings` with 3 partitions and replication factor 1 inside the Kafka container.
- [x] **HBase Schema Initialization**: Created 3 tables with required column families via `src/hbase_client.py`:
  - `meter_daily` (Column families: `h`, `a`)
  - `site_window_metrics` (Column family: `w`)
  - `alerts` (Column family: `a`)
- [x] **HappyBase Helper Functions**: Implemented deterministic row key builders:
  - `meter_daily`: `building_id|meter_type|yyyy-MM-dd`
  - `alerts`: `rev(t)|building_id` where `rev(t) = 9999999999999 - epoch_ms` (13 digits zero-padded).
- [x] **Kafka Producer Replay**: Built replay producer in `src/producer.py` publishing events with schema `event_id`, `building_id`, `meter_type`, `ts`, `reading` keyed by `building_id`.
- [x] **Spark Structured Streaming Consumer**: Implemented `src/streaming_skeleton.py` consuming from Kafka and persisting streaming micro-batches into HBase `meter_daily` via `foreachBatch`.

### 2.2 Verification Results (`tests/test_stream_to_hbase.py`)
- Replayed 100 events to `energy_readings`.
- Spark Structured Streaming consumed micro-batch 0 (100 events) and persisted to HBase.
- Verified in HBase table `meter_daily`:
  - Row `building_1|electricity|2016-01-01`: hourly columns `h:00`..`h:04` present with readings.
  - Row `building_2|electricity|2016-01-01`: hourly columns `h:00`..`h:04` present with readings.

---

## 3. Phase Completion Summary

Both "Done when" criteria for Phase 2 are verified:
1. **Member A**: Parquet lake written for all 8 meter types in `data/lake/clean_long/`.
2. **Member B**: 100 events traveled Producer → Kafka → Spark Streaming → HBase.
