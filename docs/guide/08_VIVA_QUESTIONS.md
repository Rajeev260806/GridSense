# 08: Viva & Interview Questions — 25 Core Concepts Explained

> **In short:**  
> 1. This guide prepares you for technical viva exams, project defenses, and architecture reviews with 25 curated questions and answers.  
> 2. Every answer explains the technical reasoning, physical motivation, and verified results without academic fluff.  
> 3. Topics cover dataset curation, anti-leakage rules, distributed architecture, NoSQL design, machine learning realities, and streaming benchmarks.

---

### Q1: What is GridSense and what core problem does it solve?
**Answer**: GridSense is a multi-tier big data engineering and real-time streaming platform for municipal and commercial building energy management. It solves three critical operational challenges:
1. Ingesting and validating high-frequency energy telemetry at scale without data loss.
2. Providing sub-second stream-static anomaly detection to catch equipment malfunctions.
3. Forecasting building energy demand 1-hour and 24-hours ahead to optimize grid tariffs and prevent blackouts.

---

### Q2: What dataset is GridSense built on, and how big is it?
**Answer**: It is built on the Building Data Genome 2 (BDG2), an open-source dataset by Miller et al. (2020) containing two complete calendar years (2016–2017) of hourly readings across 1,636 buildings, 19 sites, and 8 meter types (~365 MB uncompressed, 53.5 million wide readings).

---

### Q3: Why did you select 150 buildings instead of using all 1,636 buildings in BDG2?
**Answer**: Many buildings in raw BDG2 have severe data flaws, such as sensors that were only online for a few weeks or had months of missing data. To train unbiased machine learning models, we audited all 1,636 buildings across all 8,784 hours of 2016 electricity data, requiring $\ge 95.0\%$ completeness ($\ge 8,345$ valid hours). Exactly 150 buildings met this standard while adhering to our site balancing cap.

---

### Q4: What is the site cap and why was it necessary?
**Answer**: If we simply selected the buildings with the highest uptime, over 70% of the fleet would come from just two university campuses (`Bear` and `Fox`). We instituted a strict **site cap of at most 22 buildings per site**. This prevented geographic and climatic bias and forced our models to learn across 16 diverse locations in North America and Europe.

---

### Q5: What are the Option A Panther irrigation extras?
**Answer**: All 37 irrigation meters in BDG2 reside exclusively at site `Panther`. Panther electricity loggers were offline for the first 4 months of 2016, so Panther buildings failed the 95% electricity test. However, Panther irrigation meters were active and continuous. Under Option A, we included the top 8 Panther irrigation buildings ($\ge 95\%$ completeness in both 2016 and 2017) as "lake-only extras," allowing our analytical lake to cover all 8 BDG2 meter streams (158 buildings across 17 sites, 5,694,410 clean rows) without corrupting the 150-building ML feature space.

---

### Q6: How did you derive weather relative humidity?
**Answer**: The raw `weather.csv` contained air temperature ($T$) and dew point ($T_d$) but lacked relative humidity. We derived relative humidity psychrometrically using the **August-Roche-Magnus formula**:
$$\text{RH} = 100 \times \exp\left( \frac{17.625 \cdot T_d}{243.04 + T_d} - \frac{17.625 \cdot T}{243.04 + T} \right)$$
This produced valid relative humidity across all 331,166 weather records strictly bounded between 2.13% and 100.0%.

---

### Q7: What is the anti-leakage rule and how did you enforce it?
**Answer**: Data leakage occurs when future information accidentally contaminates training features. We enforced three strict rules:
1. 2016 data was used strictly for training and baseline profiling; 2017 was strictly reserved for testing and streaming replay.
2. The hour-of-week baseline (`baseline_how`) was calculated **exclusively from 2016 data**.
3. Zero test statistics (means, deviations, or future values) were used in feature imputation or model fitting.

---

### Q8: Why use DuckDB interval joins instead of Pandas shifting for lag features?
**Answer**: Simple row shifting (e.g., `df['reading'].shift(1)`) assumes continuous rows without missing timestamps. If a meter went offline for 10 hours, row-shifting pairs the reading from 11 hours ago with the current hour as if it happened 1 hour ago. DuckDB timestamp interval joins (`ON e.ts = l1.ts + INTERVAL 1 HOUR`) strictly enforce chronological causality; if an hour is missing, the lag is evaluated as `NULL`.

---

### Q9: Why did you choose Apache Kafka over RabbitMQ or simple HTTP endpoints?
**Answer**: Kafka provides distributed, high-throughput message persistence and stream buffering. Unlike RabbitMQ (designed for complex routing) or HTTP endpoints (which fail under backpressure), Kafka easily buffers millions of events during traffic bursts and allows multiple independent consumers (cleansing, cold storage, dashboard) to read from the same topic at their own pace using offset tracking.

---

### Q10: What is a Kafka partition and consumer group?
**Answer**: A **partition** is a subdivision of a Kafka topic that allows data to be split across disks and CPU cores. Our topic `energy_readings` has 3 partitions. A **consumer group** is a set of consumers that cooperate to consume data from a topic, where each partition is assigned to exactly one consumer in the group, enabling horizontal scalability.

---

### Q11: Why did you choose Apache Spark Structured Streaming?
**Answer**: Structured Streaming treats a live stream as an append-only table, allowing developers to express streaming logic using familiar SQL and DataFrame APIs. It provides native Kafka integration, built-in stateful **watermarking** to handle out-of-order events, and seamless micro-batch output sinks to HBase and Parquet.

---

### Q12: What is watermarking in streaming and what watermark duration did you choose?
**Answer**: A **watermark** is a moving threshold that tracks event time and tells Spark how long to wait for late-arriving events before dropping them or closing an aggregation window. We configured a **2-hour watermark** (`withWatermark("timestamp", "2 hours")`). Events arriving with timestamps older than 2 hours behind the maximum observed event time are discarded to prevent unbounded memory growth.

---

### Q13: What happens to malformed, duplicate, and late events in your pipeline?
**Answer**:
- **Malformed Events** (corrupt JSON, negative readings, nulls, missing timestamps): Segregated immediately into Parquet dead-letter storage (`data/cold/dead_letter/`).
- **Duplicate Events**: Dropped automatically by Spark's stateful deduplication on deterministic `event_id` within the 2-hour watermark.
- **Late Events** (arriving within watermark): Accepted and persisted to cold storage and HBase.
- **Result**: Exactly 400 dead-letter events segregated and 200 duplicates dropped during the full-year replay.

---

### Q14: Why did you choose Apache HBase and what is a wide-column NoSQL database?
**Answer**: A wide-column database organizes data into sorted rows containing flexible column families rather than fixed schemas. We chose HBase because it delivers sub-millisecond point lookups and handles massive write throughput, making it ideal for real-time sensor dashboards that need to read and update hourly meter values continuously.

---

### Q15: How does the reverse-timestamp (`rev(t)`) row key work in the HBase alerts table?
**Answer**: HBase stores rows in ascending alphabetical order by row key. Normal timestamps cause the newest records to appear at the very bottom, requiring slow table scans. We construct row keys as:
$$\text{rev}(t) = 9999999999999 - \text{epoch\_ms}$$
Because a newer event has a larger `epoch_ms`, subtracting it produces a **smaller number**. Thus, the newest alerts automatically sort to the very top of the HBase table, allowing the dashboard to read the latest alerts instantly.

---

### Q16: Why does DuckDB sit next to Apache Spark in your architecture?
**Answer**: Spark is a distributed cluster engine with heavy JVM startup overhead (5–15 seconds); it is ideal for massive multi-node ETL, unpivots, and continuous 24/7 streaming. DuckDB is an in-process C++ analytical engine that starts in 0.01 seconds and performs zero-copy queries directly over Parquet files on disk. Using Spark for batch ETL/streaming and DuckDB for ad-hoc warehouse analytics and dashboard queries gives us the best of both worlds.

---

### Q17: What machine learning models were trained and what were the forecast horizons?
**Answer**: We trained PySpark ML `LinearRegression` and `RandomForestRegressor` models for two operational horizons:
1. **Hourly Forecast (1-Step Ahead)**: Using weather, calendar flags, and `lag_1`.
2. **Day-Ahead Forecast (24-Steps Ahead)**: Using weather, calendar flags, `lag_24`, and `lag_168` (excluding `lag_1`).

---

### Q18: Why does the simple 1-hour persistence baseline beat your trained machine learning models?
**Answer**: Hourly building electricity consumption exhibits extreme serial autocorrelation ($r \approx 0.99$). A building using 50 kWh right now will almost certainly use ~50 kWh in the next hour. The persistence heuristic ($\hat{y}_t = y_{t-1}$) has zero model parameters and zero variance, achieving $R^2 = 0.9910$ and $\text{MAE} = 7.78$. Trained ML models add slight parameter variance and underperform the simple baseline (Linear Regression $\text{MAE} = 8.37$, Random Forest $\text{MAE} = 15.42$).

---

### Q19: What is the tradeoff between MAE and RMSE in your day-ahead forecast models?
**Answer**: On day-ahead forecasts, Random Forest cut RMSE by 68% over the yesterday baseline ($54.77$ vs. $170.43$) and raised $R^2$ to $0.9661$. However, the yesterday baseline achieved a lower MAE ($17.07$ vs. $20.94$). On normal, predictable days, copying yesterday's curve is very accurate; but during schedule shifts or holidays, yesterday's baseline makes catastrophic errors that blow up RMSE. Random Forest protects grid operations by preventing large outlier errors.

---

### Q20: Why did day-ahead Linear Regression collapse on 2017 test data?
**Answer**: Day-ahead Linear Regression dropped from $R^2 = 0.9788$ on validation down to $R^2 = 0.7625$ on 2017 test data ($\text{RMSE} = 144.87$). Because we trained a global pooled model across all 150 buildings without building-specific intercepts, unconstrained linear weights were destabilized by a few large-load commercial facilities undergoing operational shifts in 2017.

---

### Q21: What is the hour-of-week baseline (`baseline_how`) and how is it calculated?
**Answer**: It is a precomputed statistical profile of normal energy behavior across the 168 hours of the week ($7 \times 24 = 168$, $\text{how} \in [0, 167]$). It calculates the average consumption ($\mu$) and standard deviation ($\sigma$) for each building, meter type, and hour of the week **strictly from 2016 data**.

---

### Q22: What is the seasonality limitation of your anomaly detector?
**Answer**: The hour-of-week baseline averages all 52 weeks of 2016 into a single weekly profile, completely ignoring seasonal shifts between summer cooling and winter heating. Consequently, normal summer air conditioning loads appear as extreme standard deviation deviations against an annual average.

---

### Q23: Why did you choose $|z| \ge 13.0$ as the default anomaly threshold instead of $|z| \ge 3.0$?
**Answer**: Because the baseline lacks seasonal awareness, standard statistical thresholds like $|z| \ge 3.0$ flag 284,942 alerts (**10.965%** of all readings) due to summer temperature swings. Setting $|z| \ge 13.0$ filters out seasonal weather drift and isolates true operational anomalies (equipment stuck on, short circuits, sensor spikes), flagging **25,655 alerts (0.987%)**, meeting the operational requirement of flagging $\le 1\%$ of readings.

---

### Q24: How did you reconcile the 1-alert difference between HBase (11,880) and the batch detector (11,879)?
**Answer**: All 11,879 batch alerts were verified present in HBase (100% recall). The single additional alert in HBase was `('Lamb_education_Philomena', '2017-12-08 03:30:00')`:
- Unrounded score: $z = (122.33 - 29.3568) / 7.1518 = 12.999972...$
- In `src/streaming_pipeline.py`, z-scores were rounded to 4 decimals (`round(4)` $\to 13.0000$) before checking $|z| \ge 13.0$, evaluating as true ($13.0000 \ge 13.0$). In DuckDB batch SQL, the unrounded expression was evaluated ($12.999972 < 13.0$). It is an exact mathematical boundary event.

---

### Q25: What throughput did the system achieve during the full-year streaming replay benchmark?
**Answer**:
- **Kafka Replay Producer**: Streamed 1,218,383 messages in 166.20 seconds = **7,330.9 events/sec**.
- **PySpark Structured Streaming Consumer**: Cleansed, deduplicated, evaluated z-score joins, and sank 1,218,383 events to Parquet cold storage, dead-letter storage, and 3 HBase tables in 288.0 seconds of active processing = **4,230.5 events/sec** across 41 micro-batches.
