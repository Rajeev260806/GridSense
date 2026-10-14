# Phase 1: Data Profiling and Interface Contract

**Phase Goal:** Understand data structures and lock every schema and interface in `CONTRACT.md` so Member A and Member B can build pipelines independently without blocking each other.

**Owner(s):** Member A + Member B  
**Status:** Done and Verified (2026-10-12)

---

## 1. Data Subsets & Producer Defaults

### 1.1 Development and Machine Learning Subsets
- **Dataset Scope**: Full BDG2 dataset contains 1,636 buildings across **19 sites**.
- **Dev Slice**: Site `site_1`, buildings `building_1` and `building_2`, covering the first 3 months of 2016 electricity data.
- **ML Subset (Forecasting Set)**: 150 buildings audited for $\ge 95\%$ valid hourly readings in 2016 electricity ($\ge 8,345/8,784$ hours), balanced across **16 sites** with a site cap of $\le 22$ buildings per site (persisted in `config/ml_subset_150_ids.txt` and `config/ml_subset_150_metadata.csv`), yielding 5,477,047 raw non-null meter readings in BDG2 CSV files across 2016–2017.
- **Lake-Only Extras (Irrigation Option A)**: 8 Panther irrigation buildings (`config/lake_extras_irrigation_ids.txt`) with $\ge 95\%$ completeness in 2016 and 2017 included in Parquet lake partitions and DuckDB warehouse views as lake-only extras, bringing the data lake to **17 sites** (16 forecasting sites plus Panther; `Cockatoo` and `Swan` excluded due to incomplete 2016 data) and **158 total buildings** (yielding 5,694,410 raw non-null meter readings counted directly from BDG2 CSV files). Kept segregated out of the 150-building ML forecasting set while ensuring all 8 BDG2 meter types exist physically in the lake.

### 1.2 Streaming Producer Defaults
- **Replay Window**: 7 days of historical readings replayed sequentially.
- **Tick Interval**: 2 seconds per batch interval.
- **Fault Injection Rate**: 1% (corrupt JSON, missing fields, out-of-order timestamps).
- **Anomaly Injection Rate**: 2% (consumption spikes multiplied by 3x to 6x, or unexpected zero drops).
- **Meter Replay Scope**: Producer currently streams `electricity` only (`meter_type='electricity'`). Irrigation remains in lake/warehouse batch storage.

---

## 2. Locked Schemas (`CONTRACT.md`)

### 2.1 Lakehouse Parquet Tables (`data/lake/`)
- **`clean_long`**:
  `building_id` (string), `meter_type` (string), `ts` (timestamp), `reading` (double), `unit` (string)
- **`weather_clean`**:
  `site_id` (string), `ts` (timestamp), `airTemperature` (double), `rel_humidity` (double)
- **`metadata_clean`**:
  `building_id` (string), `site_id` (string), `primaryspaceusage` (string), `sqm` (double)
- **`baseline_how`**:
  `building_id` (string), `meter_type` (string), `how` (int: 0-167), `avg_reading` (double), `std_reading` (double)
  *Hour-of-Week Formula*: `how = (dayofweek - 1) * 24 + hour` (Monday = 1, Sunday = 7).

### 2.2 Kafka Event JSON Schema (`energy_readings`)
```json
{
  "event_id": "electricity|building_1|2016-01-01T00:00:00Z",
  "building_id": "building_1",
  "meter_type": "electricity",
  "ts": "2016-01-01T00:00:00Z",
  "reading": 123.45
}
```
*Deterministic event ID: `meter_type|building_id|ts`*

### 2.3 Apache HBase Tables & Row Key Design
1. **`meter_daily`**:
   - Row Key: `building_id|meter_type|yyyy-MM-dd`
   - Families: `h` (hourly values `h:00`..`h:23`), `a` (daily alert flags)
2. **`site_window_metrics`**:
   - Row Key: `site_id|meter_type|window_start_ts`
   - Family: `w` (`avg`, `max`, `sum`, `count`)
3. **`alerts`**:
   - Row Key: `rev(t)|building_id` where `rev(t) = 9999999999999 - epoch_ms`
   - Family: `a` (`reading`, `threshold`, `z_score`, `timestamp`)

---

## 3. Dev Slice Artifact

Generated via `src/phase1_setup.py`:
- File path: `data/dev/tiny_slice.parquet`
- Follows the exact `clean_long` schema.
- Confirmed readable by DuckDB, Spark, and Pandas.

---

## 4. Phase Completion Summary

Phase 1 provides the contract foundation preventing integration drift. Neither member needs to coordinate schema changes on an ad-hoc basis; all downstream phases conform to `CONTRACT.md`.
