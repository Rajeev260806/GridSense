# GridSense: Academic & Technical Compliance Matrix

This document maps every requirement specified in the course syllabus and **`Lab Package_Instructions.docx.md`** (*Department of Applied Mathematics and Computational Sciences, Big Data and Modern Databases - Final Package, V Semester M.Sc SS*) to the corresponding implementation, file, and verified result in the GridSense repository.

---

## 1. Executive Compliance Summary

| Requirement Category | Specification in Lab Package | Implementation Status | Satisfying File / Artifact |
| :--- | :--- | :---: | :--- |
| **Data Domain & Scope** | High-volume, high-dimensionality time series from multiple sources | **COMPLETE** | BDG2 Real Lake: 1,636 buildings, 19 sites, 8 meter types (5.69M rows) in `data/real_lake/` |
| **Data Processing Engines** | Apache Spark (RDD, SQL, ML, Streaming) & Apache Kafka | **COMPLETE** | `src/batch_etl.py`, `src/rdd_pipeline.py`, `src/spark_sql_analyses.py`, `src/forecasting.py`, `src/streaming_pipeline.py`, `src/producer_phase5.py` |
| **NoSQL Database** | Apache HBase (Wide-column data model) | **COMPLETE** | HBase Standalone (9090 Thrift / 16010 UI): tables `meter_daily`, `site_window_metrics`, `alerts` |
| **Data Warehouse** | Data Warehouse (DuckDB / Hive / Snowflake) | **COMPLETE** | Zero-copy DuckDB analytical warehouse in `src/duckdb_warehouse.py` & `src/dashboard.py` |
| **Programming Language** | Python | **COMPLETE** | Python 3.10 virtualenv (`.venv`), PySpark 3.5.0, HappyBase 1.2.0, DuckDB 0.9.2, Streamlit 1.29.0 |
| **ETL & Data Standardization** | Standardization, sorting, aggregation, validation, verification | **COMPLETE** | `src/batch_etl.py`, `src/aggregates.py`, `tests/test_real_lake.py` |
| **ML Model & Analytics** | ML model production and analytics engine | **COMPLETE** | PySpark ML Linear Regression, Random Forest, Persistence baselines in `src/forecasting.py` |
| **Real-Time Streaming** | Live stream processing, watermarks, sliding windows | **COMPLETE** | Kafka producer replay, PySpark Structured Streaming in `src/streaming_pipeline.py` |
| **Full-Year 2017 Replay** | Full 1-year continuous streaming benchmark | **COMPLETE** | Executed 1,218,383 events across 150 buildings with exact reconciliation in `docs/phases/phase-5-streaming.md` and `results/replay_benchmarks.csv` |
| **Main Branch Merge** | Remote merge dev into main | **User Remote Merge** | Workflow rule: Tool commits and pushes to dev; user merges dev into main on remote |

---

## 2. Detailed Requirement Mapping & Evidence

### Requirement 1: Data Domain, Multi-Source Integration & Preprocessing
> *"Identify and select a data domain – characterized by high-volume, high dimensionality from multiple sources. Build ETL pipelines, Data mapping and integration. Apply Transformation such as data standardization, sorting, aggregation, validation, and verification."*

- **Domain Selected**: Building Data Genome 2 (BDG2) energy time series dataset.
- **Data Sources Integrated**:
  - 8 physical meter streams: Electricity, Chilled Water, Steam, Hot Water, Gas, Water, Irrigation, Solar.
  - Localized meteorological stations: `weather.csv` (air temperature, dew point, psychrometrically derived relative humidity).
  - Building metadata: `metadata.csv` (site ID, square meters, primary space usage).
- **ETL Pipeline (`src/batch_etl.py`)**:
  - Filtered to the 150 ML forecasting buildings across 16 balanced sites (site cap $\le 22$) plus 8 Panther irrigation extras (158 total buildings across 17 sites).
  - Unpivoted wide time series into canonical long format `clean_long` using column pre-filtering to prevent Catalyst stack optimizer degradation.
  - Standardized timestamps and psychrometric relative humidity derivation using the Magnus formula ($17.625 \cdot T_d / (243.04 + T_d)$).
  - Precomputed 2016 baseline hour-of-week profile `baseline_how` (168 slots per series across 321 active 2016 series).
- **Verification Result**: [`tests/test_real_lake.py`](file:///d:/GridSense/tests/test_real_lake.py) passes checks V1–V5: exactly 5,694,410 clean non-null rows, 0 negative readings, 0 missing timestamps.

---

### Requirement 2: Spark Core RDD Transformations & Actions
> *"Your project should demonstrate: Spark RDD, Transformations, Actions."*

- **Implementation**: [`src/rdd_pipeline.py`](file:///d:/GridSense/src/rdd_pipeline.py) executed over the real Parquet lake (`data/real_lake/clean_long/meter_type=electricity`, 2.55M rows).
- **Transformations Demonstrated**:
  - `textFile`: Reading configuration files (`config/ml_subset_150_ids.txt`).
  - `filter`: Filtering valid physical readings and tracking zero-reading events.
  - `map`: Mapping row objects to key-value pairs `(building_id, reading)`.
  - `flatMap`: Flattening readings into operational classification tags.
  - `reduceByKey`: Summing energy consumption per building across the entire lake.
  - `aggregateByKey`: Simultaneously calculating sum, count, and average kWh per building in a single shuffle pass.
  - `distinct`: Counting distinct building series (152 buildings).
  - `sortBy`: Sorting buildings descending by total consumption.
  - `broadcast`: Broadcasting tariff rate dictionary across cluster workers.
  - `join`: Joining total consumption RDD with real metadata RDD (`metadata_clean.parquet`) on `building_id`.
- **Actions Demonstrated**:
  - `count`: Counting raw lines and cached record counts.
  - `first`: Retrieving first line from text file.
  - `take`: Sampling elements from transformed RDDs.
  - `takeOrdered`: Extracting top 5 consuming buildings (`Eagle_education_Peter`, `Bull_education_Dottie`, etc.).
  - `reduce`: Computing fleet-wide total electricity consumption (472,868,783.86 kWh).
  - `collect`: Materializing sample partition records for inspection.
- **Optimization & Lineage**:
  - `cache`: Persisting intermediate parsed pair RDD in worker memory.
  - `accumulator`: Shared distributed counter tracking zero-consumption readings.
  - `toDebugString`: Visualizing execution DAG lineage.
- **Verification Result**: Saved to [`results/spark_analytics/rdd_primitives_output.txt`](file:///d:/GridSense/results/spark_analytics/rdd_primitives_output.txt).

---

### Requirement 3: Spark SQL & Multi-Engine Analytical Verification
> *"Your project should demonstrate: Spark SQL & ML libraries."*

- **Implementation**: [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py) executing 8 comprehensive analytical queries over `data/real_lake`:
  1. `Query 1`: 10 largest single readings per meter type and individual meter breakdowns; 44.48-billion chilled water total is likely a unit or scaling issue in the source data, not verified, and `Eagle_education_Peter` is excluded from chilled water comparisons; meter types are strictly reported individually and never summed across disparate types.
  2. `Query 2`: 24-hour diurnal fleet demand curve (base load at 03:00, peak load at 14:00).
  3. `Query 3`: Weekend vs. weekday consumption variance (weekday electricity demand is slightly higher than weekend demand: 192.05 kWh vs. 168.20 kWh, +14.2% delta).
  4. `Query 4`: Temperature correlation with chilled water (strong positive: mean $r = +0.6580$, median $r = +0.7107$) and electricity (weak positive: mean $r = +0.1053$, median $r = +0.0836$).
  5. `Query 5`: Building Energy Use Intensity: Top EUI building is `Robin_education_Audrea` (2,584.0 m², 2-year cumulative EUI 1,947.52 kWh/m², annual EUI 973.76 kWh/m²/yr); 0 buildings have area < 100 m²; 0 buildings have annual EUI > 1,000 kWh/m²/yr; high values described as unverified, possibly wrong floor area or specialized loads.
  6. `Query 6`: Annual monthly seasonal distribution across 24 months.
  7. `Query 7`: Volatility screening by coefficient of variation ($\sigma / \mu$).
  8. `Query 8`: Data quality audit and zero-reading counts across 5.69M rows.
- **Cross-Engine Verification**:
  - Query 1 totals verified per meter type between Apache Spark SQL and DuckDB across all 5,694,410 rows.
  - **Difference**: `0.0000` across all 8 meter types (Exact mathematical parity).
- **Verification Result**: All 8 CSV outputs and markdown summary saved to [`results/spark_analytics/`](file:///d:/GridSense/results/spark_analytics/).

---

### Requirement 4: Machine Learning Forecasting & Anomaly Detection
> *"Produce a ML Model / data analytics. Your project should demonstrate: Spark SQL & ML libraries."*

- **Forecasting Implementation**: [`src/forecasting.py`](file:///d:/GridSense/src/forecasting.py)
  - Features engineered via DuckDB timestamp interval temporal joins on 2.46M rows (`hour`, `dow`, `month`, `airTemperature`, `rel_humidity`, `lag_1`, `lag_24`, `lag_168`).
  - Model splits: Train (Jan–Oct 2016: 1,048,703 rows), Validation (Nov–Dec 2016: 213,628 rows), Test 2017 (1,197,650 rows).
  - Evaluated PySpark ML `LinearRegression` and `RandomForestRegressor` with `RegressionEvaluator` (MAE, RMSE, R²), written to `results/forecast_scores.csv`:
    - Hourly: Linear Regression (MAE 8.37, RMSE 29.67, R² 0.9900) vs. 1-Hour Persistence Baseline (MAE 7.78, RMSE 28.21, **R² = 0.9910**).
    - Day-Ahead: Random Forest (MAE 20.94, **RMSE = 54.77**, R² 0.9661) and Linear Regression (MAE 21.79, **RMSE = 144.87**, R² 0.7625) vs. Yesterday Baseline (MAE 17.07, RMSE 170.43, **R² = 0.6714**).
- **Anomaly Detection Implementation**: [`src/anomaly_detector.py`](file:///d:/GridSense/src/anomaly_detector.py)
  - Stream-static z-score anomaly detector evaluated on 2017 observations against 2016 `baseline_how`.
  - Default threshold $|z| \ge 13.0$ flags exactly 25,656 alerts across 2,598,697 evaluated readings (**0.987%** fleet rate).
  - Reconciled 2017 alert rates per meter type: Electricity 0.976%, Chilled Water 0.733%, Gas 2.651%, Water 2.781%, Solar 11.762%, Hot Water 0.094%, Steam 0.024%.
- **Verification Result**: [`tests/test_anomaly_detector.py`](file:///d:/GridSense/tests/test_anomaly_detector.py) passes hand-recomputation test ($< 10^{-4}$ tolerance).

---

### Requirement 5: Real-Time Streaming Data Processing (Kafka & Spark Streaming)
> *"Your project should demonstrate: real time streaming data processing."*

- **Kafka Producer Replay (`src/producer_phase5.py`)**:
  - Live replay of real lake electricity data into Kafka topic `energy_readings` (3 partitions).
  - Controlled watermark fault injection: corrupt JSON syntax, negative readings, null values, missing timestamps, duplicate events, and late events.
- **Spark Structured Streaming Engine (`src/streaming_pipeline.py`)**:
  - 2-hour watermark deduplication on deterministic `event_id`.
  - Routing: Segregates 100% of invalid payloads to dead-letter storage (`data/cold/dead_letter/`).
  - Cold Storage: Writes valid events to partitioned Parquet files (`data/cold/events/`).
  - Query 1 Sync: Updates daily aggregates in HBase `meter_daily`.
  - Query 2 Windows: Computes 6-hour sliding windows (1-hour slide) into HBase `site_window_metrics`.
  - Query 3 Alerts: Performs real-time stream-static joins against `baseline_how` ($|z| \ge 13.0$) sinking to HBase `alerts` with reverse-timestamp row keys (`rev(t)|building_id`).
- **Benchmark Replays Executed**:
  1. **1-Week Benchmark (June 5–11, 2017)**: 23,698 events produced; 23,668 cold storage valid events, 20 dead-letter, 10 duplicates dropped, 987 `meter_daily` rows ($141 \times 7$), 177 alerts (**100% exact match with batch detector**).
  2. **1-Month Benchmark (June 1–30, 2017)**: 101,405 events produced (7,865.7 events/sec in 12.89s); 101,285 cold storage valid events, 80 dead-letter, 40 duplicates dropped, 4,251 `meter_daily` rows, 10,837 `site_window_metrics` rows, 808 alerts (**100% exact match with batch detector**). Throughput: 1,718.7 events/sec (`maxOffsetsPerTrigger: 15000`, default batch).
  3. **Full-Year Benchmark (2017 Full Year)**: 1,218,383 events produced (7,330.9 events/sec in 166.20s); 1,217,783 cold storage valid events, 400 dead-letter, 200 duplicates dropped, 51,066 `meter_daily` rows, 128,217 `site_window_metrics` rows, 11,880 alerts (**all 11,879 batch alerts matched 100% + 1 boundary reading** `Lamb_education_Philomena` at 2017-12-08 03:30:00 where unrounded $z = 12.99997$ rounded to $13.0000$ in 4-decimal precision). Throughput: 4,230.5 events/sec (`maxOffsetsPerTrigger: 30000`, HBase `batch_size: 5000`). Multi-run benchmarks saved to `results/replay_benchmarks.csv`.
- **Verification Result**: Fully documented in [`docs/phases/phase-5-streaming.md`](file:///d:/GridSense/docs/phases/phase-5-streaming.md).

---

### Requirement 6: Wide-Column Data Model (Apache HBase)
> *"DB : Hbase. Your project should demonstrate: Wide column data model."*

- **Deployment**: Apache HBase 2.1 standalone with Thrift server on port 9090 and Master UI on port 16010 via Docker Compose (`docker-compose.yml`).
- **Table Design**:
  - `meter_daily` (Column Families `h` [hourly data], `a` [alerts]): Row key format `building_id|meter_type|yyyy-MM-dd`. Currently populated with 51,066 full-year rows.
  - `site_window_metrics` (Column Family `w` [window metrics]): Row key format `site_id|meter_type|window_start_ts`. Currently populated with 128,217 full-year sliding window rows.
  - `alerts` (Column Family `a` [anomaly details]): Row key format `rev(t)|building_id` where $\text{rev}(t) = 9999999999999 - \text{epoch\_ms}$ (13 digits), ensuring newest alerts appear first in forward range scans. Currently populated with 11,880 full-year alert rows.
- **Verification Result**: Verified live connectivity, cell updates, and reverse-timestamp scans via `happybase` client and Streamlit live inspector.

---

### Requirement 7: User Interface & Interactive Mission Control
> *"Deliverable presentation and analytical reporting."*

- **Implementation**: Streamlit Mission Control Dashboard ([`src/dashboard.py`](file:///d:/GridSense/src/dashboard.py)) running on `http://localhost:8501`.
- **Panels Verified Live**:
  1. **Top KPI Summary Cards**: Dynamic replay statistics loaded from `results/replay_benchmarks.csv` supporting month and full-year views with active HBase status banner.
  2. **Live Anomaly Alerts (HBase)**: Real-time query of HBase `alerts` table (11,880 rows) + 2017 meter-type alert distribution chart with exact reconciled alert rates.
  3. **Site Sliding Windows (HBase)**: Real-time query of 128,217 sliding window rows in `site_window_metrics` + rolling demand box plot.
  4. **ML Forecasting & Baselines**: Dynamic score table loaded from `results/forecast_scores.csv` with persistence baselines and commentary.
  5. **Spark SQL & Lake Analytics**: Interactive view of all 8 Spark SQL analyses + live DuckDB SQL console.
  6. **Architecture & Stack Diagnostics**: Port status (Kafka 9092, HBase Thrift 9090, HBase UI 16010) and architecture diagram.
- **Verification Result**: Validated via browser subagent with WebP session recording and screenshot artifacts.

---

## 3. Items Pending / Next Actions

| Item | Current Status | Rationale | Next Action |
| :--- | :---: | :--- | :--- |
| **Full-Year 2017 Streaming Replay** | **COMPLETE & AUDITED** | All 1,218,383 events replayed; exact storage reconciliation and 1-alert boundary difference documented. | Done. Both month and year benchmarks recorded in `results/replay_benchmarks.csv`. |
| **Merge `dev` into `main`** | **User Action on Remote** | Updated workflow: tool pushes dev to origin; user merges on remote. | User merges dev into main on remote after push. |
