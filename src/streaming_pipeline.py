import os
import sys
import json
import time
import argparse
import logging
import happybase
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-StreamingPipeline")

# Portable Windows environment discovery
if "JAVA_HOME" not in os.environ or not os.path.exists(os.environ["JAVA_HOME"]):
    local_jdk = os.path.abspath("jdk11")
    if os.path.exists(local_jdk):
        os.environ["JAVA_HOME"] = local_jdk

if "HADOOP_HOME" not in os.environ or not os.path.exists(os.environ["HADOOP_HOME"]):
    local_hadoop = os.path.abspath("hadoop")
    if os.path.exists(local_hadoop):
        os.environ["HADOOP_HOME"] = local_hadoop

if "JAVA_HOME" in os.environ:
    os.environ["PATH"] = os.path.join(os.environ["JAVA_HOME"], "bin") + os.pathsep + os.environ.get("PATH", "")
if "HADOOP_HOME" in os.environ:
    os.environ["PATH"] = os.path.join(os.environ["HADOOP_HOME"], "bin") + os.pathsep + os.environ.get("PATH", "")

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("building_id", StringType(), True),
    StructField("meter_type", StringType(), True),
    StructField("ts", StringType(), True),
    StructField("reading", DoubleType(), True)
])

# Global cache for static baseline_how to avoid reloading on every micro-batch
_BASELINE_CACHE = None

def get_baseline_df():
    global _BASELINE_CACHE
    if _BASELINE_CACHE is None:
        import duckdb
        con = duckdb.connect()
        _BASELINE_CACHE = con.execute("""
            SELECT building_id, meter_type, how, avg_reading, std_reading
            FROM read_parquet('data/real_lake/baseline_how/*.parquet')
            WHERE std_reading IS NOT NULL AND std_reading > 0.0
        """).df()
        con.close()
        logger.info(f"Loaded {_BASELINE_CACHE.shape[0]:,} baseline_how rows into memory cache.")
    return _BASELINE_CACHE

def sink_q1_to_storage_and_hbase(batch_df, batch_id, threshold=13.0):
    """
    Q1 foreachBatch Sink:
    - Splits into valid and invalid (dead-letter).
    - Valid: Writes to cold storage 'data/cold/events/', updates HBase 'meter_daily',
      performs stream-static anomaly detection against baseline_how, and writes alerts to HBase 'alerts'.
    - Invalid: Writes to dead-letter 'data/cold/dead_letter/'.
    """
    count = batch_df.count()
    if count == 0:
        return
        
    logger.info(f"[Q1] Processing micro-batch {batch_id} ({count} raw events)...")
    pdf = batch_df.toPandas()
    
    # Valid condition: all required fields present and reading >= 0.0
    valid_mask = (
        pdf["event_id"].notna() &
        pdf["building_id"].notna() &
        pdf["meter_type"].notna() &
        pdf["ts"].notna() &
        pdf["reading"].notna() &
        (pdf["reading"] >= 0.0)
    )
    
    valid_pdf = pdf[valid_mask].copy()
    invalid_pdf = pdf[~valid_mask].copy()
    
    v_count = len(valid_pdf)
    inv_count = len(invalid_pdf)
    logger.info(f"[Q1] Micro-batch {batch_id}: {v_count} VALID, {inv_count} INVALID (Dead-Letter)")
    
    # 1. Write invalid to dead-letter folder
    if inv_count > 0:
        os.makedirs("data/cold/dead_letter", exist_ok=True)
        out_path = f"data/cold/dead_letter/batch_{batch_id}_{int(time.time()*1000)}.parquet"
        invalid_pdf.to_parquet(out_path, index=False)
        logger.info(f"[Q1] Persisted {inv_count} dead-letter events to {out_path}")
        
    # 2. Write valid to cold storage and HBase
    if v_count > 0:
        os.makedirs("data/cold/events", exist_ok=True)
        out_path = f"data/cold/events/batch_{batch_id}_{int(time.time()*1000)}.parquet"
        valid_pdf.to_parquet(out_path, index=False)
        logger.info(f"[Q1] Persisted {v_count} valid events to {out_path}")
        
        # Connect to HBase
        conn = happybase.Connection("localhost", port=9090)
        table_meter = conn.table(b"meter_daily")
        
        # A. Sync to HBase meter_daily
        with table_meter.batch(batch_size=5000) as b:
            for _, r in valid_pdf.iterrows():
                b_id = str(r["building_id"])
                m_type = str(r["meter_type"])
                ts_str = str(r["ts"])
                date_str = ts_str[:10]
                hour_str = f"h:{ts_str[11:13]}" if len(ts_str) >= 13 else "h:00"
                reading_val = str(r["reading"])
                
                row_key = f"{b_id}|{m_type}|{date_str}".encode("utf-8")
                b.put(row_key, {
                    hour_str.encode("utf-8"): reading_val.encode("utf-8"),
                    b"h:last_event": str(r["event_id"]).encode("utf-8")
                })
        logger.info(f"[Q1] Synced {v_count} valid events into HBase 'meter_daily'")
        
        # B. Stream-Static Anomaly Detection Join with baseline_how
        base_df = get_baseline_df()
        
        # Calculate how using the exact Spark formula: (dayofweek - 1) * 24 + hour
        # In Pandas: Monday=0, Sunday=6 -> Spark dayofweek: Sunday=1, Monday=2..Saturday=7
        dts = pd.to_datetime(valid_pdf["ts"])
        spark_dow = dts.dt.dayofweek.apply(lambda dow: 1 if dow == 6 else dow + 2)
        valid_pdf["how"] = ((spark_dow - 1) * 24 + dts.dt.hour).astype(int)
        
        # Inner join with baseline_how
        merged = valid_pdf.merge(base_df, on=["building_id", "meter_type", "how"], how="inner")
        merged["z_score"] = ((merged["reading"] - merged["avg_reading"]) / merged["std_reading"]).round(4)
        merged["abs_z"] = merged["z_score"].abs()
        
        alerts_df = merged[merged["abs_z"] >= threshold].copy()
        alert_count = len(alerts_df)
        
        if alert_count > 0:
            alerts_df["alert_type"] = alerts_df["z_score"].apply(
                lambda z: "HIGH_CONSUMPTION_SPIKE" if z >= threshold else "UNEXPECTED_LOW_DROP"
            )
            table_alerts = conn.table(b"alerts")
            with table_alerts.batch(batch_size=5000) as b_alert:
                for _, a_row in alerts_df.iterrows():
                    b_id = str(a_row["building_id"])
                    m_type = str(a_row["meter_type"])
                    ts_val = pd.Timestamp(a_row["ts"])
                    epoch_ms = int(ts_val.timestamp() * 1000)
                    
                    # CONTRACT.md: rev(t)|building_id where rev(t) = 9999999999999 - epoch_ms (13 digits)
                    rev_t = f"{9999999999999 - epoch_ms:013d}"
                    alert_key = f"{rev_t}|{b_id}".encode("utf-8")
                    
                    b_alert.put(alert_key, {
                        b"a:ts": str(a_row["ts"]).encode("utf-8"),
                        b"a:meter_type": m_type.encode("utf-8"),
                        b"a:reading": str(a_row["reading"]).encode("utf-8"),
                        b"a:avg_reading": str(a_row["avg_reading"]).encode("utf-8"),
                        b"a:std_reading": str(a_row["std_reading"]).encode("utf-8"),
                        b"a:z_score": str(a_row["z_score"]).encode("utf-8"),
                        b"a:alert_type": str(a_row["alert_type"]).encode("utf-8"),
                        b"a:threshold": str(threshold).encode("utf-8")
                    })
            logger.info(f"[Q3 Alerts] Sunk {alert_count} anomaly alerts (|z| >= {threshold}) to HBase 'alerts' table.")
            
        conn.close()

def sink_q2_to_hbase_window(batch_df, batch_id):
    """
    Q2 foreachBatch Sink:
    - Writes 6h window / 1h slide aggregated metrics into HBase 'site_window_metrics'.
    - Row key: site_id|meter_type|window_start_ts
    """
    count = batch_df.count()
    if count == 0:
        return
        
    logger.info(f"[Q2] Writing micro-batch {batch_id} ({count} window rows) to HBase 'site_window_metrics'...")
    pdf = batch_df.toPandas()
    
    conn = happybase.Connection("localhost", port=9090)
    table = conn.table(b"site_window_metrics")
    
    with table.batch(batch_size=5000) as b:
        for _, r in pdf.iterrows():
            site_id = str(r["site_id"])
            meter_type = str(r["meter_type"])
            window_dict = r["window"]
            window_start = str(window_dict["start"])
            window_end = str(window_dict["end"])
            
            row_key = f"{site_id}|{meter_type}|{window_start}".encode("utf-8")
            b.put(row_key, {
                b"w:avg": str(r["avg_reading"]).encode("utf-8"),
                b"w:max": str(r["max_reading"]).encode("utf-8"),
                b"w:sum": str(r["sum_reading"]).encode("utf-8"),
                b"w:count": str(r["event_count"]).encode("utf-8"),
                b"w:window_end": window_end.encode("utf-8")
            })
    conn.close()
    logger.info(f"[Q2] Window metrics ({len(pdf)} rows) successfully persisted to HBase.")

def run_streaming_pipelines(duration_seconds: int = 50, threshold: float = 13.0):
    """
    Runs Q1 (Cleansing, Deduplication, Cold Storage, HBase meter_daily & Q3 Alerts) and 
    Q2 (6h Sliding Window Metrics to HBase) concurrently.
    """
    spark = SparkSession.builder \
        .appName("GridSense-Streaming-Phase5") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.default.parallelism", "2") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")
    logger.info(f"=== Starting PySpark Streaming Pipeline (Threshold |z| >= {threshold}) ===")
    
    # 1. Ingest from Kafka topic 'energy_readings'
    kafka_source = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "energy_readings") \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", 30000) \
        .load()
        
    # 2. Parse JSON payload and preserve partition/offset for corrupt records
    parsed_stream = kafka_source.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"),
        F.col("partition").alias("k_partition"),
        F.col("offset").alias("k_offset")
    ).select(
        F.coalesce(F.col("data.event_id"), F.concat(F.lit("corrupt_"), F.col("k_partition"), F.lit("_"), F.col("k_offset"))).alias("event_id"),
        F.col("data.building_id").alias("building_id"),
        F.col("data.meter_type").alias("meter_type"),
        F.col("data.ts").alias("ts"),
        F.col("data.reading").alias("reading")
    )
    
    # 3. Add timestamp column with 2-hour watermark and deduplication on event_id
    stream_with_ts = parsed_stream.withColumn("timestamp", F.to_timestamp("ts"))
    
    # Q1 Stream: Watermarked deduplication
    deduped_q1 = stream_with_ts \
        .withWatermark("timestamp", "2 hours") \
        .dropDuplicates(["event_id"])
        
    # Start Q1 query with anomaly detector sink
    cp_q1 = os.path.abspath("checkpoint/q1_cleansing")
    os.makedirs(cp_q1, exist_ok=True)
    
    q1_sink_lambda = lambda df, b_id: sink_q1_to_storage_and_hbase(df, b_id, threshold=threshold)
    
    query1 = deduped_q1.writeStream \
        .foreachBatch(q1_sink_lambda) \
        .outputMode("update") \
        .trigger(processingTime="3 seconds") \
        .option("checkpointLocation", cp_q1) \
        .start()
        
    # Q2 Stream: 6h window / 1h slide by site_id, meter_type
    # Extract site_id dynamically from building_id prefix (e.g. Fox_education_Delma -> Fox)
    site_map_udf = F.udf(lambda b: b.split("_")[0] if b and "_" in b else "unknown", StringType())
    stream_with_site = deduped_q1.filter(F.col("timestamp").isNotNull()) \
        .withColumn("site_id", site_map_udf(F.col("building_id")))
        
    windowed_q2 = stream_with_site \
        .groupBy(
            F.window(F.col("timestamp"), "6 hours", "1 hour"),
            F.col("site_id"),
            F.col("meter_type")
        ) \
        .agg(
            F.round(F.avg("reading"), 4).alias("avg_reading"),
            F.round(F.max("reading"), 4).alias("max_reading"),
            F.round(F.sum("reading"), 4).alias("sum_reading"),
            F.count("reading").alias("event_count")
        )
        
    cp_q2 = os.path.abspath("checkpoint/q2_window")
    os.makedirs(cp_q2, exist_ok=True)
    
    query2 = windowed_q2.writeStream \
        .foreachBatch(sink_q2_to_hbase_window) \
        .outputMode("update") \
        .trigger(processingTime="3 seconds") \
        .option("checkpointLocation", cp_q2) \
        .start()
        
    logger.info(f"Both Q1 and Q2 queries active. Streaming for {duration_seconds} seconds...")
    try:
        t_end = time.time() + duration_seconds
        while time.time() < t_end:
            time.sleep(2)
            if not (query1.isActive and query2.isActive):
                break
    except Exception as e:
        logger.error(f"Streaming error: {e}")
    finally:
        query1.stop()
        query2.stop()
        spark.stop()
        logger.info("=== Streaming Queries Q1 & Q2 Stopped Cleanly ===")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GridSense Phase 5 Streaming Pipeline")
    parser.add_argument("--duration", type=int, default=60, help="Duration to run streaming pipeline in seconds (default: 60)")
    parser.add_argument("--threshold", type=float, default=13.0, help="Z-score anomaly threshold (default: 13.0)")
    parser.add_argument("--month", action="store_true", help="Run pipeline for 1-month benchmark duration (120s)")
    parser.add_argument("--year", "--full-year", dest="year", action="store_true", help="Run pipeline for full-year benchmark duration (360s)")
    args = parser.parse_args()
    
    duration = args.duration
    if args.month:
        duration = 120
    elif args.year:
        duration = 360
        
    run_streaming_pipelines(duration_seconds=duration, threshold=args.threshold)

