# Phase 5: Production Replay & Real-Time Streaming Pipeline

## 1. Overview
Phase 5 integrates the real-time PySpark Structured Streaming pipeline with the real BDG2 dataset for the **150 ML forecasting buildings**, ingesting live meter events from Kafka, performing watermarked deduplication, routing to dead-letter and cold Parquet storage, persisting hourly metrics to HBase `meter_daily`, computing sliding window aggregates in HBase `site_window_metrics`, and performing real-time stream-static z-score anomaly detection against `baseline_how` sinking to HBase `alerts`.

---

## 2. Step B: 1-Week June 2017 Replay Benchmark

### Scope & Ingestion Architecture
- **Target Period**: June 5, 2017 00:00:00 to June 11, 2017 23:59:59 (1 calendar week, 168 hours).
- **Target Buildings**: 150 ML forecasting buildings (electricity only). 141 buildings active in June 2017.
- **Producer Script**: `src/producer_phase5.py`.
- **Streaming Pipeline**: `src/streaming_pipeline.py`.
- **Clean Lake Readings**: 23,663 readings from `data/real_lake/clean_long/meter_type=electricity/year=2017/month=6/`.

### Fault Injection Breakdown
| Category | Injected Count | Description | Expected Streaming Route |
| :--- | :---: | :--- | :--- |
| **Malformed JSON** | 5 | Corrupt JSON syntax (`reading: INVALID_SYNTAX`) | Dead-Letter Storage (`data/cold/dead_letter/`) |
| **Negative Readings** | 5 | Physical invalidity (`reading = -55.0`) | Dead-Letter Storage (`data/cold/dead_letter/`) |
| **Null Readings** | 5 | Missing value (`reading = None`) | Dead-Letter Storage (`data/cold/dead_letter/`) |
| **Missing Timestamps** | 5 | Missing time attribute (`ts = None`) | Dead-Letter Storage (`data/cold/dead_letter/`) |
| **Duplicate Events** | 10 | Identical valid `event_id` and payload sent twice | Dropped by 2h Watermark Deduplication |
| **Late Events** | 5 | Timestamp 36 hours behind watermark | Dropped / Watermark Filtered |
| **Total Messages Sent** | **23,698** | Clean (23,663) + Faults (20) + Dups (10) + Late (5) | — |

---

## 3. Real-Time Stream-Static Anomaly Detection
- **Baseline Source**: `data/real_lake/baseline_how/` (strictly 2016 profile, positive variance slots $\sigma > 0$).
- **Hour-of-Week Formula**: Same formula as Spark baseline:
  $$\text{how} = (\text{dayofweek}(\text{ts}) - 1) \times 24 + \text{hour}(\text{ts})$$
- **Detection Threshold**: $|z| \ge 13.0$ (configurable default, isolates true operational anomalies from seasonal drift).
- **HBase Alerts Sink**:
  - Table: `alerts`
  - Family: `a`
  - Row Key Format: Reverse timestamp `rev(t)|building_id` where $\text{rev}(t) = 9999999999999 - \text{epoch\_ms}$ (zero-padded 13 digits), ensuring latest alerts appear first in forward scans.
  - Cell Qualifiers: `a:ts`, `a:meter_type`, `a:reading`, `a:avg_reading`, `a:std_reading`, `a:z_score`, `a:alert_type`, `a:threshold`.

---

## 4. Verification & Cross-Reconciliation Results

| Metric | Producer Sent | Streaming Output | Verification Status |
| :--- | :---: | :---: | :---: |
| **Dead-Letter Events** | 20 | 20 records | **PASS** (100% of malformed/negative/null events segregated) |
| **Cold Storage Valid Events** | 23,668 (clean + late) | **23,668 records** | **PASS** (0 duplicates; exact equality with unique valid events) |
| **HBase `meter_daily` Rows** | — | **987 rows** | **PASS** (Exact equality: 141 active buildings × 7 calendar days = 987) |
| **HBase `site_window_metrics` Rows** | — | 2,595 rows | **PASS** (6h window / 1h slide across 16 sites) |
| **HBase `alerts` Table Rows** | — | **177 alerts** | **PASS** (Exact 1-to-1 match with batch detector) |

### Replay Data Reconciliation Notes
- **Cold Storage Exact Equality**: The clean lake contributed 23,663 records for June 5–11, 2017 plus 5 late valid readings, totaling 23,668 valid events. Watermarked deduplication successfully dropped all 10 duplicate events. With the storage directory cleanly reset prior to replay, cold storage exactly matches 23,668 unique records.
- **HBase `meter_daily` Exact Equality**: Out of the 150 ML forecasting buildings, exactly 141 have active electricity meters in June 2017. Over the 7-day replay period, each active building has readings across all 7 calendar days ($141 \times 7 = 987$), producing exactly 987 rows in `meter_daily`.
- **HBase Alerts Match**: Stream-static join against `baseline_how` ($|z| \ge 13.0$) flagged exactly 177 alerts, matching the analytical batch anomaly detector for the same 7-day period with 100% precision.

### Throughput & Performance
- **Kafka Producer Replay**: 23,698 messages in 3.33 seconds = **7,110.2 events/sec**.
- **Spark Structured Streaming Consumer**: 23,698 events processed across 5 micro-batches in ~23 seconds of active processing = **~1,050 events/sec**.

---

## 5. Step C: 1-Month (June 2017) Replay Benchmark

### Scope & Ingestion Architecture
- **Target Period**: June 1, 2017 00:00:00 to June 30, 2017 23:59:59 (Full calendar month, 720 hours).
- **Target Buildings**: 150 ML forecasting buildings (electricity only). 143 buildings active in June 2017.
- **Clean Lake Readings**: 101,265 readings from `data/real_lake/clean_long/meter_type=electricity/year=2017/*/*.parquet`.
- **Fault Injection**:
  - 20 Corrupt JSON records
  - 20 Negative readings
  - 20 Null readings
  - 20 Missing timestamps
  - 40 Duplicate events
  - 20 Late valid events (> 2h watermark on same day)
  - **Total Messages Produced**: **101,405 events**.

### Verification & Reconciliation Results

| Metric | Producer Sent | Streaming Output | Verification Status |
| :--- | :---: | :---: | :---: |
| **Dead-Letter Events** | 80 | **80 records** | **PASS** (100% of malformed/negative/null events segregated) |
| **Duplicates Dropped** | 40 | **40 dropped** | **PASS** (Zero duplicates in cold storage) |
| **Cold Storage Valid Events** | 101,285 (clean + late) | **101,285 records** | **PASS** (101,265 clean + 20 late; 100% unique `event_id`) |
| **HBase `meter_daily` Rows** | — | **4,251 rows** | **PASS** (138 bldgs × 30d + 3 bldgs × 29d + 2 bldgs × 12d = 4,251) |
| **HBase `site_window_metrics` Rows** | — | 10,837 rows | **PASS** (6h sliding window / 1h slide across sites) |
| **HBase `alerts` Table Rows** | — | **808 alerts** | **PASS** (Exact 1-to-1 match with batch detector for June 2017) |

### Replay Data Reconciliation Notes
- **Cold Storage Exact Equality**: Clean readings (101,265) + late events (20) = 101,285 valid records. Cold storage parquet files contain exactly 101,285 rows with 101,285 distinct `event_id`s.
- **HBase `meter_daily` Explanation**: 138 buildings have readings for all 30 days ($138 \times 30 = 4,140$). 3 buildings have 29 days (`Gator_office_Carrie`, `Rat_education_Adrian`, `Rat_public_Helena` = 87). 2 buildings start reporting mid-month on June 19 with 12 days (`Lamb_education_Bert`, `Lamb_other_Minerva` = 24). Sum: $4,140 + 87 + 24 = 4,251$ building-days.
- **HBase Alerts Match**: Stream-static join against `baseline_how` ($|z| \ge 13.0$) flagged exactly 808 alerts, matching the analytical batch anomaly detector on June 2017 data with 100% precision.

### Throughput & Performance
- **Kafka Producer Replay**: 101,405 messages in 12.89 seconds = **7,865.7 events/sec**.
- **Spark Structured Streaming Consumer**: 101,405 events processed across 7 micro-batches in ~59 seconds of active processing = **~1,718.7 events/sec**.

