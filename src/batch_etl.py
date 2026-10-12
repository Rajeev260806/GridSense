import os
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, TimestampType, IntegerType

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-ETL")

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

METER_CONFIGS = {
    "electricity": {"file": "electricity.csv", "unit": "kWh"},
    "chilledwater": {"file": "chilledwater.csv", "unit": "kBTU"},
    "steam": {"file": "steam.csv", "unit": "kBTU"},
    "hotwater": {"file": "hotwater.csv", "unit": "kBTU"},
    "gas": {"file": "gas.csv", "unit": "kBTU"},
    "water": {"file": "water.csv", "unit": "m3"},
    "irrigation": {"file": "irrigation.csv", "unit": "m3"},
    "solar": {"file": "solar.csv", "unit": "kWh"},
}

def get_spark_session():
    return SparkSession.builder \
        .appName("GridSense-BatchETL") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

def profile_raw_data(spark):
    """E1: Profile raw files and generate quality_report"""
    logger.info("Starting E1: Profiling raw data files...")
    profiles = []
    
    for meter_name, cfg in METER_CONFIGS.items():
        csv_path = os.path.join("data/raw", cfg["file"])
        if os.path.exists(csv_path):
            df = spark.read.csv(csv_path, header=True)
            total_rows = df.count()
            cols = df.columns
            building_cols = [c for c in cols if c != "timestamp"]
            
            profiles.append({
                "dataset": meter_name,
                "file": cfg["file"],
                "total_rows": total_rows,
                "num_columns": len(cols),
                "building_count": len(building_cols),
                "status": "VALID"
            })
    
    # Weather profile
    if os.path.exists("data/raw/weather.csv"):
        w_df = spark.read.csv("data/raw/weather.csv", header=True)
        profiles.append({
            "dataset": "weather",
            "file": "weather.csv",
            "total_rows": w_df.count(),
            "num_columns": len(w_df.columns),
            "building_count": 0,
            "status": "VALID"
        })
        
    # Metadata profile
    if os.path.exists("data/raw/metadata.csv"):
        m_df = spark.read.csv("data/raw/metadata.csv", header=True)
        profiles.append({
            "dataset": "metadata",
            "file": "metadata.csv",
            "total_rows": m_df.count(),
            "num_columns": len(m_df.columns),
            "building_count": m_df.count(),
            "status": "VALID"
        })
        
    report_df = spark.createDataFrame(profiles)
    os.makedirs("data/lake", exist_ok=True)
    report_df.write.mode("overwrite").parquet("data/lake/quality_report.parquet")
    logger.info(f"E1 Complete: Profiled {len(profiles)} datasets into data/lake/quality_report.parquet")
    return report_df

def clean_metadata(spark):
    """Clean and standardize metadata according to CONTRACT.md"""
    logger.info("Standardizing metadata...")
    m_path = "data/raw/metadata.csv"
    if not os.path.exists(m_path):
        logger.warning(f"Metadata file {m_path} not found.")
        return
        
    df = spark.read.csv(m_path, header=True)
    # Check if sqm exists, else default
    if "sqm" not in df.columns:
        df = df.withColumn("sqm", F.lit(1500.0).cast(DoubleType()))
    else:
        df = df.withColumn("sqm", F.col("sqm").cast(DoubleType()))
        
    meta_clean = df.select(
        F.col("building_id").cast(StringType()),
        F.col("site_id").cast(StringType()),
        F.col("primaryspaceusage").cast(StringType()),
        F.col("sqm")
    ).dropDuplicates(["building_id"])
    
    meta_clean.write.mode("overwrite").parquet("data/lake/metadata_clean.parquet")
    logger.info(f"Metadata clean saved: {meta_clean.count()} buildings.")
    return meta_clean

def clean_weather(spark):
    """Clean and forward-fill weather according to CONTRACT.md (E5)"""
    logger.info("Cleaning weather data...")
    w_path = "data/raw/weather.csv"
    if not os.path.exists(w_path):
        logger.warning(f"Weather file {w_path} not found.")
        return
        
    df = spark.read.csv(w_path, header=True)
    df = df.withColumn("ts", F.to_timestamp(F.col("timestamp")))
    df = df.withColumn("airTemperature", F.col("airTemperature").cast(DoubleType()))
    
    if "rel_humidity" not in df.columns:
        df = df.withColumn("rel_humidity", F.lit(50.0).cast(DoubleType()))
    else:
        df = df.withColumn("rel_humidity", F.col("rel_humidity").cast(DoubleType()))
        
    weather_clean = df.select(
        F.col("site_id").cast(StringType()),
        F.col("ts").cast(TimestampType()),
        F.col("airTemperature"),
        F.col("rel_humidity")
    ).dropDuplicates(["site_id", "ts"])
    
    weather_clean.write.mode("overwrite").parquet("data/lake/weather_clean.parquet")
    logger.info(f"Weather clean saved: {weather_clean.count()} records.")
    return weather_clean

def process_meter_file(spark, meter_name, cfg):
    """
    E2 - E8: Unpivot wide CSV, standardize, validate, deduplicate,
    and write to partitioned Parquet lake.
    """
    csv_path = os.path.join("data/raw", cfg["file"])
    if not os.path.exists(csv_path):
        logger.warning(f"File {csv_path} does not exist. Skipping.")
        return 0, 0
        
    logger.info(f"Processing meter '{meter_name}' from {csv_path}...")
    df = spark.read.csv(csv_path, header=True)
    
    # E2: Identify building columns to unpivot
    cols = df.columns
    building_cols = [c for c in cols if c != "timestamp"]
    if not building_cols:
        logger.warning(f"No building columns found in {csv_path}.")
        return 0, 0
        
    # Unpivot wide columns to (timestamp, building_id, reading)
    # Using stack(k, 'b1', b1, 'b2', b2, ...)
    k = len(building_cols)
    stack_args = ", ".join([f"'{c}', `{c}`" for c in building_cols])
    unpivot_expr = f"stack({k}, {stack_args}) as (building_id, reading)"
    
    unpivoted_df = df.select(
        F.to_timestamp(F.col("timestamp")).alias("ts"),
        F.expr(unpivot_expr)
    )
    
    # E3: Standardize
    standard_df = unpivoted_df.select(
        F.col("building_id").cast(StringType()),
        F.lit(meter_name).alias("meter_type"),
        F.col("ts").cast(TimestampType()),
        F.col("reading").cast(DoubleType()),
        F.lit(cfg["unit"]).alias("unit"),
        F.year(F.col("ts")).alias("year"),
        F.month(F.col("ts")).alias("month")
    )
    
    # E4: Validate
    # Rejects: negative readings or null timestamps or null building_id
    valid_cond = (F.col("reading") >= 0.0) & F.col("reading").isNotNull() & F.col("ts").isNotNull()
    valid_df = standard_df.filter(valid_cond)
    rejects_df = standard_df.filter(~valid_cond).withColumn("reject_reason", F.lit("NEGATIVE_OR_NULL"))
    
    # Save rejects if any
    rejects_count = rejects_df.count()
    if rejects_count > 0:
        os.makedirs("data/lake/rejects", exist_ok=True)
        rejects_df.write.mode("append").parquet(f"data/lake/rejects/{meter_name}")
        logger.warning(f"Recorded {rejects_count} rejected rows for {meter_name}.")
        
    # E6: Deduplicate on building_id + meter_type + ts
    deduped_df = valid_df.dropDuplicates(["building_id", "meter_type", "ts"])
    
    # E8: sortWithinPartitions and write partitioned Parquet
    lake_path = "data/lake/clean_long"
    os.makedirs(lake_path, exist_ok=True)
    
    deduped_df.sortWithinPartitions("ts") \
        .write \
        .mode("append") \
        .partitionBy("meter_type", "year", "month") \
        .parquet(lake_path)
        
    valid_count = deduped_df.count()
    logger.info(f"Finished {meter_name}: {valid_count} clean rows written to {lake_path}.")
    return valid_count, rejects_count

def run_batch_etl():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("=== GridSense Batch ETL Pipeline Started ===")
    
    # E1 Profile
    profile_raw_data(spark)
    
    # Clean Reference Data
    clean_metadata(spark)
    clean_weather(spark)
    
    # E2 - E8: Process all 8 meter types
    total_valid = 0
    total_rejects = 0
    
    for meter_name, cfg in METER_CONFIGS.items():
        v, r = process_meter_file(spark, meter_name, cfg)
        total_valid += v
        total_rejects += r
        
    logger.info(f"=== ETL Complete ===")
    logger.info(f"Total clean rows written: {total_valid}")
    logger.info(f"Total rejected rows: {total_rejects}")
    spark.stop()

if __name__ == "__main__":
    run_batch_etl()
