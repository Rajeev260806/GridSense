import os
import sys
import logging
import argparse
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

def build_aggregates(use_real=False):
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    if use_real:
        clean_long_path = "data/real_lake/clean_long"
        meta_path = "data/real_lake/metadata_clean.parquet"
        agg_daily_path = "data/real_lake/agg_building_daily"
        agg_site_path = "data/real_lake/agg_site_hourly"
        baseline_path = "data/real_lake/baseline_how"
        
        # Load 150 forecasting building IDs (excluding the 8 extras)
        with open("config/ml_subset_150_ids.txt") as f:
            target_150_ids = [line.strip() for line in f if line.strip()]
        logger.info(f"Targeting REAL lake aggregates ({clean_long_path}). Baseline restricted to {len(target_150_ids)} forecasting buildings.")
    else:
        clean_long_path = "data/lake/clean_long"
        meta_path = "data/lake/metadata_clean.parquet"
        agg_daily_path = "data/lake/agg_building_daily"
        agg_site_path = "data/lake/agg_site_hourly"
        baseline_path = "data/lake/baseline_how"
        target_150_ids = None
        logger.info(f"Targeting MOCK lake aggregates ({clean_long_path}).")
        
    logger.info("Starting Task E9: Precomputing analytical aggregate tables...")
    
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
    os.makedirs(agg_daily_path, exist_ok=True)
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
    os.makedirs(agg_site_path, exist_ok=True)
    agg_site.write.mode("overwrite").partitionBy("meter_type", "year").parquet(agg_site_path)
    logger.info(f"Saved agg_site_hourly: {agg_site.count()} rows.")
    
    # 3. baseline_how: Hour-of-Week baseline (2016 ONLY - Anti-leakage rule)
    logger.info("Computing baseline_how (strictly 2016 data only)...")
    df_2016 = df.filter(F.col("year") == 2016)
    if target_150_ids is not None:
        df_2016 = df_2016.filter(F.col("building_id").isin(target_150_ids))
    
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
    os.makedirs(baseline_path, exist_ok=True)
    baseline_how.write.mode("overwrite").parquet(baseline_path)
    logger.info(f"Saved baseline_how (2016 only): {baseline_how.count()} rows.")
    
    logger.info("=== Task E9 Completed Successfully ===")
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GridSense Precomputed Aggregates")
    parser.add_argument("--real", action="store_true", help="Build aggregates on real lake data in data/real_lake")
    args = parser.parse_args()
    build_aggregates(use_real=args.real)
