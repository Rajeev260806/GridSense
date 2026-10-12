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
