# GridSense Interface Contract (CONTRACT.md)

## 1. Data Subsets & Defaults
- **Dev Slice**: Site `site_1`, buildings `building_1` and `building_2`, first 3 months of 2016 electricity data.
- **ML Subset**: 150 buildings audited for $\ge 95\%$ valid hourly readings in 2016 electricity ($\ge 8,345/8,784$ hours), balanced across 16 sites with a site cap of $\le 22$ buildings per site (Fox 17, Lamb 16, Bull 13, Eagle 13, Rat 12, Hog 12, Bobcat 9, Robin 8, Bear 8, Peacock 8, Moose 7, Wolf 7, Gator 6, Shrew 6, Crow 5, Mouse 3) stratified across real BDG2 space usage types with fixed seed `42` (persisted in `config/ml_subset_150_ids.txt` and `config/ml_subset_150_metadata.csv`):
  - Space Usage Mix: Education (68, 45.3%), Office (28, 18.7%), Entertainment/Public Assembly (18, 12.0%), Lodging/Residential (15, 10.0%), Public Services (11, 7.3%), Healthcare (3, 2.0%), Parking (3, 2.0%), Other (3, 2.0%), Warehouse/Storage (1, 0.7%). Total = 150 buildings (100.0%).
  - Meter Coverage: Electricity (150/150, 100%), Chilled Water (71/150, 47.3%), Steam (40/150, 26.7%), Hot Water (34/150, 22.7%), Gas (19/150, 12.7%), Water (10/150, 6.7%), Solar (3/150, 2.0%), Irrigation (0/150, 0.0% — all BDG2 irrigation meters reside at site Panther which had ~38% offline data in Jan–Apr 2016).
  - Weather Relative Humidity Rule: BDG2 `weather.csv` provides `airTemperature` ($T$) and `dewTemperature` ($T_d$); relative humidity (`rel_humidity`) is derived using the standard Magnus psychrometric formula: $RH = 100 \times \frac{\exp((17.625 \cdot T_d)/(243.04 + T_d))}{\exp((17.625 \cdot T)/(243.04 + T))}$.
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
