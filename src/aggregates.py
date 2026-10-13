import os
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-Aggregates")

# Portable environment discovery on Windows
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

def get_spark():
    return SparkSession.builder \
        .appName("GridSense-Aggregates") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

def build_aggregates():
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("Starting Task E9: Precomputing analytical aggregate tables...")
    
    clean_long_path = "data/lake/clean_long"
    meta_path = "data/lake/metadata_clean.parquet"
    
    # Read clean long
    df = spark.read.parquet(clean_long_path)
    meta_df = spark.read.parquet(meta_path)
    
    # 1. agg_building_daily
    logger.info("Computing agg_building_daily...")
    agg_daily = df.withColumn("date", F.to_date("ts")) \
        .groupBy("building_id", "meter_type", "date", "year", "month") \
        .agg(
            F.round(F.sum("reading"), 4).alias("total_reading"),
            F.round(F.avg("reading"), 4).alias("avg_reading"),
            F.round(F.max("reading"), 4).alias("max_reading"),
            F.round(F.min("reading"), 4).alias("min_reading"),
            F.count("reading").alias("reading_count")
        )
    agg_daily_path = "data/lake/agg_building_daily"
    agg_daily.write.mode("overwrite").partitionBy("meter_type", "year").parquet(agg_daily_path)
    logger.info(f"Saved agg_building_daily: {agg_daily.count()} rows.")
    
    # 2. agg_site_hourly (Join with metadata on building_id)
    logger.info("Computing agg_site_hourly...")
    df_with_site = df.join(meta_df.select("building_id", "site_id"), on="building_id", how="left")
    
    agg_site = df_with_site.groupBy("site_id", "meter_type", "ts", "year", "month") \
        .agg(
            F.round(F.sum("reading"), 4).alias("total_site_reading"),
            F.round(F.avg("reading"), 4).alias("avg_site_reading"),
            F.countDistinct("building_id").alias("active_buildings")
        )
    agg_site_path = "data/lake/agg_site_hourly"
    agg_site.write.mode("overwrite").partitionBy("meter_type", "year").parquet(agg_site_path)
    logger.info(f"Saved agg_site_hourly: {agg_site.count()} rows.")
    
    # 3. baseline_how: Hour-of-Week baseline (2016 ONLY - Anti-leakage rule)
    logger.info("Computing baseline_how (strictly 2016 data only)...")
    df_2016 = df.filter(F.col("year") == 2016)
    
    # Spark dayofweek: 1 = Sunday, 2 = Monday, ..., 7 = Saturday
    # CONTRACT.md: how = (dayofweek - 1) * 24 + hour (0 to 167)
    df_2016_how = df_2016.withColumn(
        "how", 
        ((F.dayofweek("ts") - 1) * 24 + F.hour("ts")).cast(IntegerType())
    )
    
    baseline_how = df_2016_how.groupBy("building_id", "meter_type", "how") \
        .agg(
            F.round(F.avg("reading"), 4).alias("avg_reading"),
            F.round(F.coalesce(F.stddev("reading"), F.lit(0.0)), 4).alias("std_reading")
        )
    baseline_path = "data/lake/baseline_how"
    baseline_how.write.mode("overwrite").parquet(baseline_path)
    logger.info(f"Saved baseline_how (2016 only): {baseline_how.count()} rows.")
    
    logger.info("=== Task E9 Completed Successfully ===")
    spark.stop()

if __name__ == "__main__":
    build_aggregates()
