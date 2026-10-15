# GridSense Interface Contract (CONTRACT.md)

## 1. Data Subsets & Defaults
- **Dataset Scope**: The full BDG2 dataset contains 1,636 buildings across **19 sites** (`Bear`, `Bobcat`, `Bull`, `Cockatoo`, `Crow`, `Eagle`, `Fox`, `Gator`, `Hog`, `Lamb`, `Moose`, `Mouse`, `Panther`, `Peacock`, `Rat`, `Robin`, `Shrew`, `Swan`, `Wolf`).
- **Dev Slice**: Site `site_1`, buildings `building_1` and `building_2`, first 3 months of 2016 electricity data.
- **Forecasting Set (ML Subset)**: Exactly 150 buildings audited for $\ge 95\%$ valid hourly readings in 2016 electricity ($\ge 8,345/8,784$ hours; 2016 only), balanced across **16 sites** with a site cap of $\le 22$ buildings per site (Fox 17, Lamb 16, Bull 13, Eagle 13, Rat 12, Hog 12, Bobcat 9, Robin 8, Bear 8, Peacock 8, Moose 7, Wolf 7, Gator 6, Shrew 6, Crow 5, Mouse 3) stratified across real BDG2 space usage types with fixed seed `42` (persisted in `config/ml_subset_150_ids.txt` and `config/ml_subset_150_metadata.csv`). In 2017, the mean completeness is 92.7% and a few buildings stop recording early; forecast evaluation scores use only buildings with at least 80% of 2017 data (135 buildings):
  - Space Usage Mix: Education (68, 45.3%), Office (28, 18.7%), Entertainment/Public Assembly (18, 12.0%), Lodging/Residential (15, 10.0%), Public Services (11, 7.3%), Healthcare (3, 2.0%), Parking (3, 2.0%), Other (3, 2.0%), Warehouse/Storage (1, 0.7%). Total = 150 buildings (100.0%).
  - Meter Coverage (in Forecasting Set): Electricity (150/150, 100%), Chilled Water (71/150, 47.3%), Steam (40/150, 26.7%), Hot Water (34/150, 22.7%), Gas (19/150, 12.7%), Water (10/150, 6.7%), Solar (3/150, 2.0%), Irrigation (0/150, 0.0% — kept out of the forecasting set because site Panther electricity had ~38% offline data in Jan–Apr 2016).
  - Raw Non-Null Readings Count: Exactly 5,477,047 valid non-null hourly meter readings counted directly from the raw BDG2 meter CSV files across 2016–2017 for the 150 forecasting buildings.
  - Weather Relative Humidity Rule: BDG2 `weather.csv` provides `airTemperature` ($T$) and `dewTemperature` ($T_d$); relative humidity (`rel_humidity`) is derived using the standard Magnus psychrometric formula: $RH = 100 \times \frac{\exp((17.625 \cdot T_d)/(243.04 + T_d))}{\exp((17.625 \cdot T)/(243.04 + T))}$.
- **Lake-Only Extras (Option A — Multi-Meter Pipeline Extras)**:
  - Exactly **8 Panther irrigation buildings** (`Panther_lodging_Juliet`, `Panther_lodging_Drew`, `Panther_lodging_Arlene`, `Panther_lodging_Janice`, `Panther_lodging_Paulette`, `Panther_office_Antonette`, `Panther_lodging_Ricky`, `Panther_education_Richard`) audited for $\ge 95\%$ valid irrigation hours in both 2016 and 2017 with max gap $\le 6$ hours in 2016 (persisted in `config/lake_extras_irrigation_ids.txt`).
  - Included as lake-only extras in Parquet lake partitions (`clean_long`) and DuckDB warehouse views, bringing the data lake to **17 sites** (16 forecasting sites plus Panther; `Cockatoo` and `Swan` excluded due to missing/incomplete 2016 data) and **158 total buildings**.
  - Exact Raw Reading Breakdown (5,694,410 total non-null readings counted directly from BDG2 meter CSV files):
    - **150 Forecasting Buildings (5,477,047 readings)**: Electricity 2,524,763 (150 blds), Chilled Water 1,207,550 (71 blds), Steam 631,852 (40 blds), Hot Water 579,955 (34 blds), Gas 326,365 (19 blds), Water 155,070 (10 blds), Solar 51,492 (3 blds), Irrigation 0 (0 blds).
    - **8 Panther Extras (217,363 readings)**: Irrigation 136,941 (8 blds), plus secondary meters: Water 34,642 (2 blds: `Panther_lodging_Janice` 17,460, `Panther_lodging_Juliet` 17,182), Electricity 28,309 (2 blds: `Panther_lodging_Janice` 14,155, `Panther_office_Antonette` 14,154), Gas 17,471 (1 bld: `Panther_lodging_Ricky` 17,471).
    - **Combined 158 Lake Buildings Total**: Electricity 2,553,072 (152 blds), Chilled Water 1,207,550 (71 blds), Steam 631,852 (40 blds), Hot Water 579,955 (34 blds), Gas 343,836 (20 blds), Water 189,712 (11 buildings with active readings out of 12 columns in raw CSV; `Bobcat_education_Alissa` has an allocated water column with 0 non-null readings in 2016–2017), Irrigation 136,941 (8 blds), Solar 51,492 (3 blds). Total = 5,694,410.
  - Keeps irrigation strictly segregated out of the 150-building ML forecasting set while ensuring all 8 BDG2 meter types have real physical data in the lake.
- **Producer Defaults**:
  - Replay window: 7 days
  - Tick seconds: 2
  - Fault injection rate: 1%
  - Anomaly injection rate: 2%
  - Meter scope: Kafka replay producer currently streams **electricity only** (`meter_type='electricity'`). Irrigation readings reside in the lake and warehouse batch layers.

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

*Note on Series Coverage*: Across 2016–2017, the 150 forecasting buildings have 326 active meter series. However, exactly 5 non-electricity secondary meter series at site `Peacock` have zero readings in 2016 (installed/metered starting in 2017): `Peacock_lodging_Wes` (steam), `Peacock_lodging_Francesca` (steam), `Peacock_public_Kelvin` (chilledwater), `Peacock_lodging_Chloe` (steam), and `Peacock_public_Kelvin` (steam). Because `baseline_how` is strictly precomputed from 2016 data only to prevent test set data leakage, it contains exactly **321 series** $\times 168 = \mathbf{53,928}$ rows.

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
