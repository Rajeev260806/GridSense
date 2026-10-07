# GridSense Interface Contract (CONTRACT.md)

## 1. Data Subsets & Defaults
- **Dev Slice**: Site `site_1`, buildings `building_1` and `building_2`, first 3 months of 2016 electricity data.
- **ML Subset**: 150 buildings from sites `site_1`, `site_2`, `site_3` (Fixed seed: 42).
- **Producer Defaults**:
  - Replay window: 7 days
  - Tick seconds: 2
  - Fault injection rate: 1%
  - Anomaly injection rate: 2%

## 2. Lake Schemas (Parquet)

### `clean_long`
| Column | Type | Description |
|--------|------|-------------|
| `building_id` | string | Unique building identifier |
| `meter_type` | string | e.g., electricity, chilledwater |
| `ts` | timestamp | Timestamp of reading |
| `reading` | double | Meter reading value |
| `unit` | string | e.g., kWh |

### `weather_clean`
| Column | Type | Description |
|--------|------|-------------|
| `site_id` | string | Unique site identifier |
| `ts` | timestamp | Timestamp of reading |
| `airTemperature` | double | Air temperature in Celsius |
| `rel_humidity` | double | Relative humidity |

### `metadata_clean`
| Column | Type | Description |
|--------|------|-------------|
| `building_id` | string | Unique building identifier |
| `site_id` | string | Unique site identifier |
| `primaryspaceusage` | string | e.g., Office, Education |
| `sqm` | double | Square meters |

### `baseline_how`
| Column | Type | Description |
|--------|------|-------------|
| `building_id` | string | Unique building identifier |
| `meter_type` | string | e.g., electricity |
| `how` | int | Hour of week (0 to 167) |
| `avg_reading` | double | Average reading for this hour of week |
| `std_reading` | double | Standard deviation for this hour of week |

### `features_electricity`
| Column | Type | Description |
|--------|------|-------------|
| `building_id` | string | Unique building identifier |
| `ts` | timestamp | Timestamp |
| `reading` | double | Target variable |
| `lag_1` | double | Reading at t-1 |
| `lag_24` | double | Reading at t-24 |
| `lag_168` | double | Reading at t-168 |
| `mean_24` | double | Mean of previous 24 hours |
| `hour` | int | Hour of day (0-23) |
| `dow` | int | Day of week (0-6) |
| `month` | int | Month (1-12) |
| `weekend` | int | 1 if weekend, 0 otherwise |
| `airTemperature`| double | Temperature |

### `predictions`
| Column | Type | Description |
|--------|------|-------------|
| `building_id` | string | Unique building identifier |
| `ts` | timestamp | Timestamp |
| `actual` | double | Actual reading |
| `predicted` | double | Predicted reading |
| `baseline_t1` | double | Persistence baseline (t-1) |
| `baseline_t24`| double | Yesterday baseline (t-24) |

## 3. Kafka Event JSON Schema
Events produced to the `energy_readings` topic:
```json
{
  "event_id": "electricity|building_1|2016-01-01T00:00:00Z",
  "building_id": "building_1",
  "meter_type": "electricity",
  "ts": "2016-01-01T00:00:00Z",
  "reading": 123.45
}
```
*(event_id = `meter_type|building_id|ts`)*

## 4. HBase Tables & Row Keys

### `meter_daily`
- **Row Key**: `building_id|meter_type|yyyy-MM-dd`
- **Column Families**:
  - `h`: hourly aggregates/data
  - `a`: alerts generated for this meter/day

### `site_window_metrics`
- **Row Key**: `site_id|meter_type|window_start_ts`
- **Column Families**:
  - `w`: window metrics (avg, max, sum, count)

### `alerts`
- **Row Key**: `rev(t)|building_id` *(where `rev(t)` = 9999999999999 - epoch_ms, zero-padded to 13 digits)*
- **Column Families**:
  - `a`: alert details (timestamp, reading, threshold, z-score)

## 5. Folder Layout & Formulas
- **Folder Layout**:
  - `/data/raw/`: Raw CSV files
  - `/data/dev/`: Dev slices and tiny files for testing
  - `/data/lake/`: Processed Parquet tables
  - `/data/cold/`: Cold storage for raw streaming events
- **Hour-of-Week Formula**:
  `how = (dayofweek - 1) * 24 + hour`
  *(assuming dayofweek is 1 for Monday, 7 for Sunday)*
