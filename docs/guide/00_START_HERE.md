# 00: Start Here — An Introduction to GridSense

> **In short:**  
> 1. GridSense is a big data and real-time streaming platform that tracks, predicts, and flags abnormal energy usage across 158 buildings.  
> 2. It acts like an air traffic control center for power grids, catching equipment spikes in seconds while analyzing two full years of historical data.  
> 3. This guide breaks down the whole platform in simple words so anyone can understand how the data flows from raw files to live charts.

---

## 1. What GridSense Is (In Plain English)

Imagine you are in charge of power for a large university campus or an entire city district with 150 commercial office towers, science laboratories, and school buildings. 

Every single building has smart meters clicking away every hour, measuring electricity, cooling water, gas, and steam. If an air conditioner gets stuck on maximum over a holiday weekend, or a water pump breaks and runs dry, thousands of dollars and megawatts are wasted before anyone notices an electric bill a month later.

**GridSense is the control tower that prevents this.** 

Think of GridSense like a **hospital patient monitoring system**, but for buildings:
- When a building’s power reading arrives, GridSense checks its "vital signs" in real time (within 3 seconds).
- If a building suddenly consumes 13 times more energy than its normal historical behavior, GridSense sounds an alarm immediately.
- It also looks into the future, predicting how much energy each building will need tomorrow so the grid operator does not get hit with blackouts or surge prices.
- At the same time, it safely stores two full years of history so engineers can run deep analytical reports in seconds.

---

## 2. The Problems GridSense Solves

1. **Information Overload**: 1,600+ buildings generating millions of readings creates massive files that cause standard desktop software (like Excel) to freeze or crash. GridSense uses distributed computing engines to process millions of rows effortlessly.
2. **Messy Real-World Data**: In the real world, sensors lose power, network connections drop, and computers send corrupt or duplicate messages. GridSense cleans and validates incoming data on the fly, dropping duplicates and trapping corrupt messages into a "dead-letter" box.
3. **The Speed vs. Depth Dilemma**: You need sub-second answers for emergency alerts, but you also need deep multi-year statistical averages. GridSense solves this by using a dual-engine architecture: a fast streaming engine for live alerts, and a fast analytical engine for multi-year reports.

---

## 3. High-Level System Architecture (ASCII Map)

Here is how data travels through GridSense from raw files all the way to the operator's screen:

```
                  [ Real-World Meter Readings ]
                     (Building Data Genome 2)
                                │
         ┌──────────────────────┴──────────────────────┐
         ▼                                             ▼
 [ Real-Time Streaming Path ]                 [ Analytical Lakehouse Path ]
         │                                             │
         ▼                                             ▼
  1. Kafka Producer                             1. PySpark Batch ETL
     Reads 2017 data and transmits                 Cleans raw files, filters to 158 bldgs,
     it as a live message stream.                  and calculates relative humidity.
         │                                             │
         ▼                                             ▼
  2. Kafka Message Broker                       2. Partitioned Parquet Lake
     (Topic: energy_readings)                      5,694,410 clean rows saved in
     Holds incoming messages safely.               efficient, compressed files on disk.
         │                                             │
         ▼                                             ├───────────────────┐
  3. PySpark Structured Streaming                      ▼                   ▼
     - Cleans & validates incoming rows         3. DuckDB Warehouse   4. PySpark ML
     - Filters duplicates with a 2h watermark      Runs fast SQL         Trains Linear
     - Computes 6h rolling averages                analytics across      Regression &
     - Checks z-score anomaly formula              all 5.69M rows.       Random Forest
         │                                             │                 forecasters.
         ├──────────────┬──────────────┐               │                   │
         ▼              ▼              ▼               ▼                   ▼
     [Dead-Letter] [Cold Storage] [HBase NoSQL]   [8 SQL Reports]     [Forecast Scores]
     Bad data      Clean Parquet  Fast database   Diurnal curves,     Results saved to
     segregated    files saved    storing daily   EUI, weather        CSV files.
     safely.       to disk.       summaries and   correlations.
                                  live alerts.         │                   │
                                       │               │                   │
                                       └───────────────┼───────────────────┘
                                                       ▼
                                      [ Mission Control Dashboard ]
                                       Streamlit web app on port 8501
                                       (Live alerts, charts, & analytics)
```

---

## 4. Beginner's Glossary

If you are new to big data, here are the terms you need to know:

- **Batch Processing**: Working with a complete batch of historical data that has already been collected (like reading a finished book from start to end).
- **Streaming Processing**: Processing data one record (or small bundle of records) at a time as it happens (like listening to a live radio broadcast).
- **Apache Kafka**: A high-speed digital conveyor belt (message broker). Systems drop messages onto Kafka, and other systems pick them up immediately.
- **Topic**: A named channel on Kafka (like a radio frequency). Our topic is `energy_readings`.
- **Partition**: A subdivision of a topic that allows multiple workers to read and write at the same time.
- **Apache Spark**: A lightning-fast distributed computing engine that splits big data tasks across multiple CPU cores or computers.
- **RDD (Resilient Distributed Dataset)**: Spark’s foundational building block: a collection of items spread across memory that can be transformed in parallel.
- **DataFrame**: A table of data with named columns, similar to a spreadsheet or SQL table, optimized by Spark.
- **Structured Streaming**: Spark’s system for running SQL queries continuously on live streams of data.
- **Watermark**: A time boundary in streaming that tells Spark how late an event is allowed to arrive before being dropped. We use a 2-hour watermark.
- **Micro-Batch**: A technique where Spark bundles incoming streaming data into small 2-to-5 second chunks for processing.
- **Apache HBase**: A wide-column NoSQL database designed for fast key-based lookups and high-volume writes.
- **Row Key**: The unique identifier for a row in HBase. In HBase, rows are automatically sorted by their row key.
- **Reverse Timestamp (`rev(t)`)**: A clever trick where we subtract the current time from a huge number (`9999999999999 - timestamp`). Because HBase sorts row keys from smallest to largest, subtracting time causes the newest events to appear first.
- **Parquet**: A modern, column-oriented file format that compresses data heavily and allows queries to read only the columns they need.
- **DuckDB**: An ultra-fast, in-process analytical SQL engine (like SQLite, but designed for fast analytical queries over millions of rows).
- **Z-Score**: A statistical measure of how many standard deviations a value is away from the average ($\frac{x - \mu}{\sigma}$). A high z-score means the reading is very unusual.
- **EUI (Energy Use Intensity)**: The energy consumed divided by the floor area ($\text{kWh} / \text{m}^2$). It lets you fairly compare a tiny school to a giant skyscraper.
- **MAE (Mean Absolute Error)**: The average absolute difference between the predicted value and the actual value. Lower is better.
- **RMSE (Root Mean Squared Error)**: Similar to MAE, but penalizes large forecasting mistakes much more heavily. Lower is better.
- **$R^2$ (R-Squared)**: A score between 0 and 1 indicating how well a model explains variance. 1.0 means perfect prediction; 0.0 means no better than guessing the average.
- **Persistence Baseline**: The simplest possible forecast heuristic: predicting that the next hour will be identical to the current hour ($\hat{y}_{t} = y_{t-1}$).
- **Data Leakage**: A critical mistake in machine learning where information from the future is accidentally shown to a model during training.

---

## 5. Guide Sitemap

To explore every corner of the platform in detail, read these guides in order:

| Guide File | What You Will Learn |
| :--- | :--- |
| [**01_DATASET.md**](01_DATASET.md) | What the Building Data Genome 2 is, why we picked 150 buildings, how we cleaned the weather, and what the raw files look like. |
| [**02_TECH_STACK.md**](02_TECH_STACK.md) | Why we chose Kafka, Spark, HBase, Parquet, and DuckDB, how HBase tables and reverse keys work, and what alternatives exist. |
| [**03_PHASES.md**](03_PHASES.md) | A complete walkthrough of how GridSense was built across Phases 0 through 6, what files were created, and what was tested. |
| [**04_FEATURES_AND_MODELS.md**](04_FEATURES_AND_MODELS.md) | How we predicted energy demand, why we used lags, what the anti-leakage rule is, and why simple persistence beat machine learning. |
| [**05_RESULTS_AND_STATS.md**](05_RESULTS_AND_STATS.md) | All the real numbers: ETL row counts, 8 Spark SQL findings, anomaly detection alert rates, and streaming replay benchmarks. |
| [**06_DIFFICULTIES.md**](06_DIFFICULTIES.md) | An honest retrospective of every bug, data quality trap, and technical barrier we encountered, and how we solved each one. |
| [**07_HOW_TO_RUN.md**](07_HOW_TO_RUN.md) | A foolproof, step-by-step recipe to start Docker, run the ETL, train models, launch the streaming pipeline, and open the dashboard. |
| [**08_VIVA_QUESTIONS.md**](08_VIVA_QUESTIONS.md) | 25 likely exam and interview questions with crisp, direct answers covering architecture, design decisions, and tradeoffs. |
