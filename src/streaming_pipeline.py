import os
import sys
import json
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import happybase

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-StreamingQ1Q2")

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

BUILDING_SITE_MAP = {
    "building_1": "site_1",
    "building_2": "site_1"
}

def sink_q1_to_storage_and_hbase(batch_df, batch_id):
    """
    Q1 foreachBatch Sink:
    - Splits into valid and invalid.
    - Valid: Writes to cold storage 'data/cold/events/' and updates HBase 'meter_daily'.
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
    
    valid_pdf = pdf[valid_mask]
    invalid_pdf = pdf[~valid_mask]
    
    v_count = len(valid_pdf)
    inv_count = len(invalid_pdf)
    logger.info(f"[Q1] Micro-batch {batch_id}: {v_count} VALID, {inv_count} INVALID (Dead-Letter)")
    
    # Write invalid to dead-letter folder
    if inv_count > 0:
        os.makedirs("data/cold/dead_letter", exist_ok=True)
        out_path = f"data/cold/dead_letter/batch_{batch_id}.parquet"
        invalid_pdf.to_parquet(out_path, index=False)
        logger.info(f"[Q1] Persisted {inv_count} dead-letter events to {out_path}")
        
    # Write valid to cold storage and HBase
    if v_count > 0:
        os.makedirs("data/cold/events", exist_ok=True)
        out_path = f"data/cold/events/batch_{batch_id}.parquet"
        valid_pdf.to_parquet(out_path, index=False)
        logger.info(f"[Q1] Persisted {v_count} valid events to {out_path}")
        
        # Persist to HBase meter_daily
        conn = happybase.Connection("localhost", port=9090)
        table = conn.table(b"meter_daily")
        
        with table.batch() as b:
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
        conn.close()
        logger.info(f"[Q1] Synced {v_count} valid events into HBase 'meter_daily'")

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
    
    with table.batch() as b:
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

def run_streaming_pipelines(duration_seconds: int = 35):
    """
    Runs Q1 (Cleansing, Deduplication & Cold Storage) and 
    Q2 (6h Sliding Window Metrics to HBase) concurrently.
    """
    spark = SparkSession.builder \
        .appName("GridSense-Streaming-Q1-Q2") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.default.parallelism", "2") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("=== Starting PySpark Streaming Queries Q1 & Q2 ===")
    
    # 1. Ingest from Kafka topic 'energy_readings'
    kafka_source = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "energy_readings") \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", 500) \
        .load()
        
    # 2. Parse JSON payload with explicit schema
    parsed_stream = kafka_source.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*")
    
    # 3. Add timestamp column with 2-hour watermark and deduplication on event_id
    stream_with_ts = parsed_stream.withColumn("timestamp", F.to_timestamp("ts"))
    
    # Q1 Stream: Watermarked deduplication
    deduped_q1 = stream_with_ts \
        .withWatermark("timestamp", "2 hours") \
        .dropDuplicates(["event_id"])
        
    # Start Q1 query
    cp_q1 = os.path.abspath("checkpoint/q1_cleansing")
    os.makedirs(cp_q1, exist_ok=True)
    
    query1 = deduped_q1.writeStream \
        .foreachBatch(sink_q1_to_storage_and_hbase) \
        .outputMode("update") \
        .trigger(processingTime="5 seconds") \
        .option("checkpointLocation", cp_q1) \
        .start()
        
    # Q2 Stream: 6h window / 1h slide by site_id, meter_type
    site_map_udf = F.udf(lambda b: BUILDING_SITE_MAP.get(b, "site_1"), StringType())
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
        .trigger(processingTime="5 seconds") \
        .option("checkpointLocation", cp_q2) \
        .start()
        
    logger.info(f"Both Q1 and Q2 queries active. Streaming for {duration_seconds} seconds...")
    try:
        query1.awaitTermination(timeout=duration_seconds)
        query2.awaitTermination(timeout=duration_seconds)
    except Exception as e:
        logger.error(f"Streaming error: {e}")
    finally:
        query1.stop()
        query2.stop()
        spark.stop()
        logger.info("=== Streaming Queries Q1 & Q2 Stopped Cleanly ===")

if __name__ == "__main__":
    run_streaming_pipelines(duration_seconds=35)
