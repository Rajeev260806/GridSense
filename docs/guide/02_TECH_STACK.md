# 02: The Technology Stack — Tools, Roles & Tradeoffs

> **In short:**  
> 1. GridSense pairs Apache Spark, Kafka, and HBase for high-volume streaming and distributed storage with DuckDB for instant zero-copy analytical queries.  
> 2. Every technology was chosen to solve a specific latency, throughput, or persistence requirement rather than using a one-size-fits-all database.  
> 3. This guide explains what each tool does in simple terms, what alternatives exist, and how each tool is configured in our codebase.

---

## 1. Summary of Pinned Technologies

| Technology | Category | Version | Role in GridSense | Key File(s) |
| :--- | :--- | :---: | :--- | :--- |
| **Apache Kafka** | Message Broker | 3.7.0 (KRaft) | High-speed ingestion queue buffering incoming readings | `src/producer_phase5.py` |
| **Spark Core (RDD)** | Distributed Compute | 3.5.0 | Low-level distributed transformations and actions | `src/rdd_pipeline.py` |
| **Spark SQL** | Structured Analytics | 3.5.0 | Multi-meter analytical queries and data quality screening | `src/spark_sql_analyses.py` |
| **Spark Streaming** | Stream Engine | 3.5.0 | Micro-batch deduplication, windowing, and anomaly joins | `src/streaming_pipeline.py` |
| **Spark MLlib** | Machine Learning | 3.5.0 | Linear Regression and Random Forest demand forecasting | `src/forecasting.py` |
| **Apache HBase** | NoSQL Database | 2.1 | Wide-column storage for daily summaries and live alerts | `src/streaming_pipeline.py` |
| **Apache Parquet** | Storage Format | 1.0 (Snappy) | Compressed, columnar cold lake and dead-letter files | `data/real_lake/`, `data/cold/` |
| **DuckDB** | In-Process SQL | 0.9.2 | Ultra-fast analytical warehouse views and feature engineering | `src/duckdb_warehouse.py` |
| **Docker Compose** | Infrastructure | 3.8 | Orchestrating Kafka and HBase in isolated containers | `docker-compose.yml` |
| **Streamlit** | Web Interface | 1.29.0 | Interactive operations mission control dashboard | `src/dashboard.py` |

*(Note: Weather relative humidity is psychrometrically derived in our batch ETL using the August-Roche-Magnus formula).*

---

## 2. Tool-by-Tool Deep Dive

### 1. Apache Kafka
- **What it is in simple words**: A high-speed digital conveyor belt. When smart meters record power, they drop JSON messages onto Kafka. Even if downstream processors slow down, Kafka holds the messages safely in memory and disk without dropping them.
- **Why we chose it**: It handles tens of thousands of messages per second with minimal latency and decouples data producers from consumers.
- **What else we could have used**: RabbitMQ (better for complex message routing, but slower for massive streaming throughput) or Apache Pulsar (more complex to deploy).
- **How it is used in GridSense**: Configured in KRaft mode (no ZooKeeper needed) on port `9092` with topic `energy_readings` (3 partitions).
  - *Files*: [`src/producer_phase5.py`](file:///d:/GridSense/src/producer_phase5.py) produces messages; [`src/streaming_pipeline.py`](file:///d:/GridSense/src/streaming_pipeline.py) subscribes as a consumer.
- **Concrete Example**: The producer serializes a reading into JSON:
  `{"event_id": "electricity|Fox_office_Tristan|2017-06-05T00:00:00Z", "building_id": "Fox_office_Tristan", "reading": 42.5}` and publishes it to `energy_readings` with `key="Fox_office_Tristan"`.

---

### 2. Apache Spark Core (RDDs)
- **What it is in simple words**: Spark’s foundational distributed engine. An **RDD (Resilient Distributed Dataset)** is a collection of records partitioned across multiple CPU cores that can be processed in parallel.
- **Why we chose it**: Demonstrates understanding of core distributed computing primitives (map, reduce, shuffle, and broadcast) beneath high-level SQL abstractions.
- **What else we could have used**: Pure Python `multiprocessing` (limited to one machine) or Hadoop MapReduce (much slower due to heavy disk writes between stages).
- **How it is used in GridSense**: Executed across 2.55 million clean electricity rows in [`src/rdd_pipeline.py`](file:///d:/GridSense/src/rdd_pipeline.py).
- **Concrete Example**: Using `aggregateByKey` to calculate total consumption, count of readings, and average consumption in a single shuffle pass:
  ```python
  agg_rdd = pair_rdd.aggregateByKey(
      (0.0, 0),
      lambda acc, val: (acc[0] + val, acc[1] + 1),
      lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1])
  )
  ```

---

### 3. Apache Spark SQL & DataFrames
- **What it is in simple words**: Spark’s structured query engine. It translates familiar SQL queries into highly optimized execution plans via its **Catalyst Optimizer**.
- **Why we chose it**: Allows complex joins, window aggregations, and multi-file scans across millions of Parquet rows with automatic query optimization.
- **What else we could have used**: Trino/Presto (requires a full coordinator/worker cluster setup) or Hive on MapReduce (significantly slower).
- **How it is used in GridSense**: Used in [`src/spark_sql_analyses.py`](file:///d:/GridSense/src/spark_sql_analyses.py) to execute 8 analytical queries across 5.69M lake rows.
- **Concrete Example**: Computing diurnal 24-hour demand curves across all commercial buildings:
  ```sql
  SELECT HOUR(ts) as hour_of_day, AVG(reading) as avg_kwh
  FROM clean_long WHERE meter_type = 'electricity'
  GROUP BY HOUR(ts) ORDER BY hour_of_day;
  ```

---

### 4. Apache Spark Structured Streaming
- **What it is in simple words**: A streaming engine that treats a live incoming stream of data as an append-only table, executing continuous micro-batch queries.
- **Why we chose it**: Provides native integration with Kafka, built-in **watermarking** to handle late-arriving events, and stateful deduplication.
- **What else we could have used**: Apache Flink (true record-by-record streaming, but higher operational complexity) or Kafka Streams (Java-only, harder to pair with Python ML pipelines).
- **How it is used in GridSense**: In [`src/streaming_pipeline.py`](file:///d:/GridSense/src/streaming_pipeline.py), processing micro-batches with a 2-hour watermark and sinking to HBase.
- **Concrete Example**: Deduplicating events within a 2-hour window:
  ```python
  deduped = stream.withWatermark("timestamp", "2 hours").dropDuplicates(["event_id"])
  ```

---

### 5. Apache Spark MLlib
- **What it is in simple words**: Spark’s distributed machine learning library.
- **Why we chose it**: Capable of training regressors over millions of feature rows without loading all data into single-node Python memory.
- **What else we could have used**: Scikit-Learn (restricted to single-node RAM) or XGBoost (excellent, but adds native C++ library dependencies).
- **How it is used in GridSense**: In [`src/forecasting.py`](file:///d:/GridSense/src/forecasting.py), training `LinearRegression` and `RandomForestRegressor` models for 1-hour and 24-hour ahead energy forecasting.
- **Concrete Example**: Assembling temporal and lag features into a Spark ML vector:
  ```python
  assembler = VectorAssembler(inputCols=["hour", "dayofweek", "airTemperature", "lag_1"], outputCol="features")
  ```

---

### 6. Apache HBase (Wide-Column NoSQL)
- **What it is in simple words**: A distributed, sorted, multi-dimensional key-value database built on top of Hadoop concepts. Instead of rigid SQL tables with fixed columns, rows in HBase can have flexible "column families" and millions of dynamic columns.
- **Why we chose it**: Provides sub-millisecond point lookups and high-throughput write performance, making it ideal for live sensor dashboards.
- **What else we could have used**: Apache Cassandra (similar distributed wide-column model) or MongoDB (document store, but slower range scans over timestamp keys).
- **How it is used in GridSense**: Runs inside Docker on port `9090` (Thrift gateway) and `16010` (Master Web UI).

#### The 3 HBase Tables in GridSense:
1. `meter_daily`:
   - **Column Family**: `h` (hourly readings).
   - **Row Key**: `building_id|meter_type|YYYY-MM-DD` (e.g., `Fox_office_Tristan|electricity|2017-06-05`).
   - **Columns**: `h:00`, `h:01`, ..., `h:23` holding the kWh reading for each hour, plus `h:last_event`.
2. `site_window_metrics`:
   - **Column Family**: `w` (window statistics).
   - **Row Key**: `site_id|meter_type|window_start_ts` (e.g., `Fox|electricity|2017-06-05 00:00:00`).
   - **Columns**: `w:avg`, `w:max`, `w:sum`, `w:count`, `w:window_end`.
3. `alerts`:
   - **Column Family**: `a` (alert metadata).
   - **Row Key**: Reverse-timestamp key format `rev(t)|building_id`.
   - **Columns**: `a:ts`, `a:meter_type`, `a:reading`, `a:avg_reading`, `a:std_reading`, `a:z_score`, `a:alert_type`, `a:threshold`.

#### Step-by-Step Explanation of the Reverse-Timestamp (`rev(t)`) Row Key
In HBase, all rows are stored in **lexicographical (alphabetical) ascending order** by their row key.
- If you use a normal timestamp (`2017-01-01`, `2017-01-02`), the oldest readings are at the top, and the newest readings are buried at the bottom.
- When a dashboard wants to show the *10 newest alerts*, it would have to scan through millions of rows to reach the end, which is very slow.
- To fix this, GridSense uses a **reverse timestamp key**:
  1. Convert the event timestamp into milliseconds since epoch (e.g., `1496620800000`).
  2. Subtract this number from a huge constant:
     $$\text{rev}(t) = 9999999999999 - \text{epoch\_ms}$$
  3. Format the result as a zero-padded 13-digit string.
  4. Append the building ID: `8503379199999|Fox_office_Tristan`.
- **The Result**: A newer event has a larger `epoch_ms`, which means $9999999999999 - \text{epoch\_ms}$ becomes a **smaller number**. Because HBase sorts smallest first, the newest alerts automatically appear at the very top of the table! The dashboard can read the top 10 rows instantly without sorting.

---

### 7. Apache Parquet
- **What it is in simple words**: A columnar, compressed file format. In a standard CSV file, data is written row by row. In Parquet, data is stored column by column and compressed using algorithms like Snappy.
- **Why we chose it**: If a query only wants to calculate the average `reading`, Parquet completely ignores the other columns on disk, cutting disk I/O and query time by up to 90%.
- **What else we could have used**: CSV (huge file sizes, slow to parse) or Apache ORC (similar columnar format, but less ubiquitous in Python/DuckDB ecosystems).
- **How it is used in GridSense**: Used for all lake storage (`data/real_lake/clean_long/`) partitioned by `meter_type` and `year`, as well as cold streaming storage (`data/cold/events/`).
- **Concrete Example**: A single Parquet partition `meter_type=electricity/year=2017/` stores millions of readings in small, snappy-compressed chunks.

---

### 8. DuckDB: Why It Sits Next to Spark
- **What it is in simple words**: An ultra-fast, in-process analytical SQL database (often called the "SQLite for analytics").
- **Why DuckDB sits next to Spark**:
  - **Spark’s Strength**: Spark is a distributed cluster engine. It excels at massive multi-stage unpivots, heavy data shuffling, and continuous 24/7 streaming pipelines. However, starting a Spark job requires launching a Java Virtual Machine (JVM), allocating executor memory, and initializing task threads—introducing 5 to 15 seconds of startup overhead for every command.
  - **DuckDB’s Strength**: DuckDB is a lightweight C++ library that runs inside the Python process itself. It starts in **0.01 seconds** and can query Parquet files on disk with zero memory copying (**zero-copy reads**).
  - **The Partnership**: We use **Spark** for the heavy lifting (batch ETL, live Kafka streaming, and distributed machine learning) and **DuckDB** for instantaneous analytical warehouse views, feature engineering temporal joins, and interactive Streamlit dashboard queries.
- **What else we could have used**: SQLite (too slow for multi-million row aggregations because it is row-based) or Snowflake/ClickHouse (requires running a dedicated external database server).
- **How it is used in GridSense**: In [`src/duckdb_warehouse.py`](file:///d:/GridSense/src/duckdb_warehouse.py), [`src/forecasting.py`](file:///d:/GridSense/src/forecasting.py), and [`src/dashboard.py`](file:///d:/GridSense/src/dashboard.py).
- **Concrete Example**: DuckDB performing instantaneous interval joins to build 1-hour, 24-hour, and 168-hour lags without loading the lake into RAM:
  ```sql
  SELECT e.building_id, e.ts, e.reading, l1.reading AS lag_1
  FROM clean_long e
  LEFT JOIN clean_long l1 ON e.building_id = l1.building_id AND e.ts = l1.ts + INTERVAL 1 HOUR;
  ```

---

### 9. Docker & Docker Compose
- **What it is in simple words**: A tool that packages complex software (like Kafka and HBase) into isolated containers so they run identically on any computer with a single command.
- **Why we chose it**: Running distributed Java systems like HBase and Kafka directly on Windows often leads to classpath errors and port conflicts. Docker isolates them cleanly.
- **How it is used in GridSense**: Controlled via [`docker-compose.yml`](file:///d:/GridSense/docker-compose.yml), running container `gridsense-kafka-1` on port 9092 and container `gridsense-hbase-1` on ports 9090, 16010, and 2181.

---

### 10. Streamlit
- **What it is in simple words**: A pure-Python framework for building interactive, web-based data dashboards.
- **Why we chose it**: It allows engineers to turn Python data scripts into reactive web applications without writing complex JavaScript or HTML.
- **What else we could have used**: Grafana (great for time series, but harder to embed custom Python ML scoring forms) or Dash/Plotly (more boilerplate code).
- **How it is used in GridSense**: The frontend mission control console in [`src/dashboard.py`](file:///d:/GridSense/src/dashboard.py), running on `http://localhost:8501`.

---

### 11. Git Workflow: Separation of `dev` and `main`
- **What it is in simple words**: The rules governing how code changes are saved and merged into the project repository.
- **Why we chose this workflow**: In professional software engineering, automated systems should never push directly to the production branch (`main`).
- **How it is used in GridSense**:
  - The AI assistant and developer work strictly on the `dev` branch.
  - Commits are pushed to remote using `git push origin dev`.
  - The project owner reviews the code on GitHub and executes the pull request merge into `main` directly on the remote host.
