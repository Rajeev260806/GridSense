import os
import sys
import json
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import happybase

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-StreamingSkeleton")

# Ensure local portable JDK 11 and Hadoop winutils are discovered on Windows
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
    StructField("event_id", StringType(), False),
    StructField("building_id", StringType(), False),
    StructField("meter_type", StringType(), False),
    StructField("ts", StringType(), False),
    StructField("reading", DoubleType(), False)
])

def write_batch_to_hbase(batch_df, batch_id):
    """
    ForeachBatch writer that writes streaming events into HBase 'meter_daily'
    """
    count = batch_df.count()
    if count == 0:
        return
        
    logger.info(f"Writing micro-batch {batch_id} ({count} events) to HBase 'meter_daily'...")
    rows = batch_df.collect()
    
    connection = happybase.Connection("localhost", port=9090)
    table = connection.table(b"meter_daily")
    
    with table.batch() as b:
        for row in rows:
            building_id = row["building_id"]
            meter_type = row["meter_type"]
            ts_str = row["ts"]  # e.g., 2016-01-01T00:00:00Z
            date_str = ts_str[:10]  # yyyy-MM-dd
            hour_str = f"h:{ts_str[11:13]}" if len(ts_str) >= 13 else "h:00"
            reading = str(row["reading"])
            
            row_key = f"{building_id}|{meter_type}|{date_str}".encode("utf-8")
            b.put(row_key, {
                hour_str.encode("utf-8"): reading.encode("utf-8"),
                b"h:last_event_id": row["event_id"].encode("utf-8")
            })
            
    connection.close()
    logger.info(f"Micro-batch {batch_id} successfully persisted to HBase.")

def run_streaming_skeleton(duration_seconds: int = 15):
    """
    Reads from Kafka topic 'energy_readings' and sinks to HBase.
    Runs for duration_seconds or until interrupted.
    """
    spark = SparkSession.builder \
        .appName("GridSense-StreamingSkeleton") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("Starting Spark Structured Streaming from Kafka...")
    
    # Read from Kafka
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "energy_readings") \
        .option("startingOffsets", "earliest") \
        .load()
        
    # Parse JSON
    parsed_stream = kafka_stream.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*")
    
    # Sinks via foreachBatch to HBase
    checkpoint_dir = os.path.abspath("checkpoint/p2_skeleton")
    os.makedirs(checkpoint_dir, exist_ok=True)
    
    query = parsed_stream.writeStream \
        .foreachBatch(write_batch_to_hbase) \
        .outputMode("update") \
        .option("checkpointLocation", checkpoint_dir) \
        .start()
        
    logger.info(f"Stream query started. Processing for {duration_seconds} seconds...")
    try:
        query.awaitTermination(timeout=duration_seconds)
    except Exception as e:
        logger.error(f"Streaming error: {e}")
    finally:
        query.stop()
        spark.stop()
        logger.info("Streaming query stopped successfully.")

if __name__ == "__main__":
    run_streaming_skeleton(duration_seconds=20)
