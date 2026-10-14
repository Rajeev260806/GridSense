# GridSense Architecture Guide

This document describes the high-level architecture, pipeline flows, storage layers, and interfaces of the GridSense system.

---

## 1. System Overview

GridSense combines two core pipelines to handle building energy analytics:
1. **The Fast Path (Streaming & Real-Time Serving)**: Low-latency event streaming from Kafka into Spark Structured Streaming, updating rolling window statistics and persisting alerts into Apache HBase.
2. **The Analytical Path (Lakehouse Batch & Machine Learning)**: Batch ETL jobs in PySpark processing wide raw meter readings into partitioned Parquet tables, queried via DuckDB and modeled using PySpark ML.

```
                          [Raw Smart Meter Data (BDG2)]
                                       │
            ┌──────────────────────────┴──────────────────────────┐
            ▼                                                     ▼
  ┌───────────────────────┐                             ┌───────────────────────┐
  │  ANALYTICAL LAKEHOUSE │                             │  STREAMING PIPELINE   │
  │      (Batch Path)     │                             │      (Fast Path)      │
  ├───────────────────────┤                             ├───────────────────────┤
  │ PySpark Batch ETL     │                             │ Kafka Replay Producer │
  │ Unpivots wide CSVs to │                             │ Topic:                │
  │ long Parquet tables   │                             │ `energy_readings`     │
  │                       │                             │                       │
  │ Parquet Data Lake     │                             │ Spark Streaming       │
  │ `data/lake/`          │                             │ Watermarked dedupe,   │
  │ Partitioned by month  │                             │ 6h window aggregates  │
  │                       │                             │ & z-score anomaly     │
  │ DuckDB In-Memory      │                             │                       │
  │ Sub-second SQL queries│                             │ Apache HBase (NoSQL)  │
  │ over Parquet views    │                             │ `meter_daily`         │
  │                       │                             │ `site_window_metrics` │
  │ Spark ML Forecasting  │                             │ `alerts`              │
  │ Linear Regression &   │                             │                       │
  │ Random Forest models  │                             │                       │
  └───────────┬───────────┘                             └───────────┬───────────┘
              │                                                     │
              └──────────────────────────┬──────────────────────────┘
                                         ▼
                        [Streamlit Operations Dashboard]
                (Live HBase alerts, DuckDB analytics, and ML KPIs)
```

---

## 2. Infrastructure Stack & Ports

| Component | Technology | Version | Port(s) | Role |
|---|---|---|---|---|
| **Message Broker** | Apache Kafka (KRaft) | 3.7.0 (Docker) | `9092` | Ingests real-time meter readings; partitioned by `building_id`. |
| **Stream Engine** | Apache Spark | 3.5.0 (PySpark) | In-process | Consumes Kafka stream, computes micro-batches, writes to HBase. |
| **NoSQL Database** | Apache HBase | 2.1 (Docker) | `9090` (Thrift), `16010` (Web UI), `2181` (ZK) | Fast point-lookups and daily aggregate storage. |
| **Analytical Engine**| DuckDB | 0.9.2 | In-process | Analytical SQL engine querying Parquet files directly without servers. |
| **Data Lake** | Apache Parquet | Snappy compressed | Filesystem | Partitioned columnar store for historical and feature data. |
| **Web Dashboard** | Streamlit | 1.29.0 | `8501` | Mission control UI visualizing live metrics, alerts, and forecasts. |

---

## 3. Storage & Schema Specifications

Detailed interface definitions are maintained in [CONTRACT.md](file:///d:/GridSense/CONTRACT.md).

### 3.0 Dataset Scope & Subsets
- **Full BDG2 Dataset**: 1,636 buildings across **19 sites** (`Bear`, `Bobcat`, `Bull`, `Cockatoo`, `Crow`, `Eagle`, `Fox`, `Gator`, `Hog`, `Lamb`, `Moose`, `Mouse`, `Panther`, `Peacock`, `Rat`, `Robin`, `Shrew`, `Swan`, `Wolf`), 8 meter types, 10 files (~364.98 MB uncompressed in `data/real_raw/`, totaling 53,561,832 wide meter cell slots and 331,166 weather rows).
- **ML Forecasting Set (150 Buildings)**: Exactly 150 buildings audited for $\ge 95\%$ valid hourly readings in 2016 electricity ($\ge 8,345/8,784$ hours), balanced across **16 sites** (Fox 17, Lamb 16, Bull 13, Eagle 13, Rat 12, Hog 12, Bobcat 9, Robin 8, Bear 8, Peacock 8, Moose 7, Wolf 7, Gator 6, Shrew 6, Crow 5, Mouse 3 with site cap $\le 22$), stratified across real BDG2 space usage types with fixed seed `42` (`config/ml_subset_150_ids.txt`). Yields 5,477,047 raw non-null meter readings counted directly from BDG2 CSV files across 2016–2017: Electricity 2,524,763 (150 blds), Chilled Water 1,207,550 (71 blds), Steam 631,852 (40 blds), Hot Water 579,955 (34 blds), Gas 326,365 (19 blds), Water 155,070 (10 blds), Solar 51,492 (3 blds), Irrigation 0 (0 blds).
- **Lake-Only Extras (Option A — 8 Buildings)**: 8 Panther irrigation buildings (`Panther_lodging_Juliet`, `Panther_lodging_Drew`, `Panther_lodging_Arlene`, `Panther_lodging_Janice`, `Panther_lodging_Paulette`, `Panther_office_Antonette`, `Panther_lodging_Ricky`, `Panther_education_Richard`) with $\ge 95\%$ valid irrigation hours and max gaps $\le 6$ hours in 2016 (`config/lake_extras_irrigation_ids.txt`). Kept out of the ML forecasting set, but included in Parquet lake partitions and DuckDB warehouse views so all 8 meter types have real physical representation. This brings the data lake to **17 sites** (16 forecasting sites plus Panther; `Cockatoo` and `Swan` excluded due to missing/incomplete 2016 data) and **158 total buildings**.
  - **Secondary Meters & Extras Count (217,363 readings)**: Irrigation 136,941 (8 blds), Water 34,642 (2 blds: `Panther_lodging_Janice` 17,460, `Panther_lodging_Juliet` 17,182), Electricity 28,309 (2 blds: `Panther_lodging_Janice` 14,155, `Panther_office_Antonette` 14,154), Gas 17,471 (1 bld: `Panther_lodging_Ricky` 17,471).
  - **Combined 158 Lake Buildings Total**: 5,694,410 raw non-null meter readings counted directly from BDG2 CSV files (Electricity 2,553,072; Chilled Water 1,207,550; Steam 631,852; Hot Water 579,955; Gas 343,836; Water 189,712; Irrigation 136,941; Solar 51,492).
- **Development Slice**: 2 buildings (`building_1`, `building_2`), first 3 months of 2016 electricity data (`data/dev/tiny_slice.parquet`).
- **Streaming Producer Scope**: Replay producer currently streams `electricity` only (`meter_type='electricity'`). Irrigation readings reside in the batch lake layer.

### 3.1 Data Lakehouse (`data/lake/`)
- **`clean_long`**: Core meter observation table unpivoted from raw wide matrices.
  - Columns: `building_id` (string), `meter_type` (string), `ts` (timestamp), `reading` (double), `unit` (string).
  - Partitioning: `meter_type / year / month`.
- **`weather_clean`**: Cleaned hourly weather observations.
  - Columns: `site_id` (string), `ts` (timestamp), `airTemperature` (double), `rel_humidity` (double).
- **`metadata_clean`**: Building attributes.
  - Columns: `building_id` (string), `site_id` (string), `primaryspaceusage` (string), `sqm` (double).
- **`baseline_how`**: Precomputed baseline table for anomaly detection.
  - Columns: `building_id` (string), `meter_type` (string), `how` (int: 0 to 167), `avg_reading` (double), `std_reading` (double).
  - Hour-of-Week formula: `how = (dayofweek - 1) * 24 + hour`.

### 3.2 Kafka Event Schema (`energy_readings`)
Events are published as UTF-8 JSON payloads:
```json
{
  "event_id": "electricity|building_1|2016-01-01T00:00:00Z",
  "building_id": "building_1",
  "meter_type": "electricity",
  "ts": "2016-01-01T00:00:00Z",
  "reading": 123.45
}
```
- **Key**: `building_id` (ensuring all readings for a building hit the same partition in chronological order).
- **Event ID**: Deterministic unique identifier `meter_type|building_id|ts`.

### 3.3 Apache HBase Tables
1. **`meter_daily`**:
   - **Row Key**: `building_id|meter_type|yyyy-MM-dd`
   - **Family `h`**: Hourly readings and metrics (`h:00` to `h:23`).
   - **Family `a`**: Daily alert flags.
2. **`site_window_metrics`**:
   - **Row Key**: `site_id|meter_type|window_start_ts`
   - **Family `w`**: Rolling metrics (`w:avg`, `w:max`, `w:sum`, `w:count`).
3. **`alerts`**:
   - **Row Key**: `rev(t)|building_id` where `rev(t) = 9999999999999 - epoch_ms` (zero-padded to 13 digits).
   - *Design rationale*: HBase sorts row keys lexicographically. Subtracting the timestamp from the maximum value ensures newest alerts appear first during forward scans.
   - **Family `a`**: Alert attributes (`a:ts`, `a:reading`, `a:baseline_avg`, `a:z_score`).
