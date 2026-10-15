import os
import sys
import logging
import argparse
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

def load_target_building_ids(config_files=None):
    """Load target building IDs from config files if available."""
    if config_files is None:
        config_files = [
            "config/ml_subset_150_ids.txt",
            "config/lake_extras_irrigation_ids.txt"
        ]
    target_ids = set()
    for cfg in config_files:
        if os.path.exists(cfg):
            with open(cfg, "r") as f:
                for line in f:
                    bid = line.strip()
                    if bid and not bid.startswith("#"):
                        target_ids.add(bid)
    return target_ids

def get_spark_session():
    return SparkSession.builder \
        .appName("GridSense-BatchETL") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

def profile_raw_data(spark, raw_dir="data/raw", lake_dir="data/lake", target_ids=None):
    """E1: Profile raw files and generate quality_report"""
    logger.info(f"Starting E1: Profiling raw data files from {raw_dir}...")
    profiles = []
    
    for meter_name, cfg in METER_CONFIGS.items():
        csv_path = os.path.join(raw_dir, cfg["file"])
        if os.path.exists(csv_path):
            df = spark.read.csv(csv_path, header=True)
            total_rows = df.count()
            cols = df.columns
            building_cols = [c for c in cols if c != "timestamp"]
            if target_ids:
                building_cols = [c for c in building_cols if c in target_ids]
            
            profiles.append({
                "dataset": meter_name,
                "file": cfg["file"],
                "total_rows": total_rows,
                "num_columns": len(cols),
                "building_count": len(building_cols),
                "status": "VALID"
            })
    
    # Weather profile
    w_path = os.path.join(raw_dir, "weather.csv")
    if os.path.exists(w_path):
        w_df = spark.read.csv(w_path, header=True)
        profiles.append({
            "dataset": "weather",
            "file": "weather.csv",
            "total_rows": w_df.count(),
            "num_columns": len(w_df.columns),
            "building_count": 0,
            "status": "VALID"
        })
        
    # Metadata profile
    m_path = os.path.join(raw_dir, "metadata.csv")
    if os.path.exists(m_path):
        m_df = spark.read.csv(m_path, header=True)
        profiles.append({
            "dataset": "metadata",
            "file": "metadata.csv",
            "total_rows": m_df.count(),
            "num_columns": len(m_df.columns),
            "building_count": m_df.count(),
            "status": "VALID"
        })
        
    report_df = spark.createDataFrame(profiles)
    os.makedirs(lake_dir, exist_ok=True)
    report_df.write.mode("overwrite").parquet(os.path.join(lake_dir, "quality_report.parquet"))
    logger.info(f"E1 Complete: Profiled {len(profiles)} datasets into {lake_dir}/quality_report.parquet")
    return report_df

def clean_metadata(spark, raw_dir="data/raw", lake_dir="data/lake", target_ids=None):
    """Clean and standardize metadata according to CONTRACT.md"""
    logger.info(f"Standardizing metadata from {raw_dir}...")
    m_path = os.path.join(raw_dir, "metadata.csv")
    if not os.path.exists(m_path):
        logger.warning(f"Metadata file {m_path} not found.")
        return None
        
    df = spark.read.csv(m_path, header=True)
    
    # Filter target buildings if specified
    if target_ids:
        df = df.filter(F.col("building_id").isin(list(target_ids)))
        
    # Standardize column names if needed
    col_names = df.columns
    # Support primaryspaceusage or primary_use
    if "primaryspaceusage" in col_names:
        df = df.withColumn("primaryspaceusage", F.col("primaryspaceusage").cast(StringType()))
    elif "primary_use" in col_names:
        df = df.withColumn("primaryspaceusage", F.col("primary_use").cast(StringType()))
    else:
        df = df.withColumn("primaryspaceusage", F.lit("Unknown").cast(StringType()))
        
    # Check if sqm exists, else default or compute from sqft
    if "sqm" in col_names:
        df = df.withColumn("sqm", F.col("sqm").cast(DoubleType()))
    elif "square_feet" in col_names:
        df = df.withColumn("sqm", (F.col("square_feet").cast(DoubleType()) * 0.092903))
    else:
        df = df.withColumn("sqm", F.lit(1500.0).cast(DoubleType()))
        
    meta_clean = df.select(
        F.col("building_id").cast(StringType()),
        F.col("site_id").cast(StringType()),
        F.col("primaryspaceusage").cast(StringType()),
        F.col("sqm")
    ).dropDuplicates(["building_id"])
    
    out_path = os.path.join(lake_dir, "metadata_clean.parquet")
    meta_clean.write.mode("overwrite").parquet(out_path)
    count = meta_clean.count()
    logger.info(f"Metadata clean saved to {out_path}: {count} buildings.")
    return meta_clean

def clean_weather(spark, raw_dir="data/raw", lake_dir="data/lake"):
    """Clean and compute relative humidity using Magnus formula according to CONTRACT.md (E5)"""
    logger.info(f"Cleaning weather data from {raw_dir}...")
    w_path = os.path.join(raw_dir, "weather.csv")
    if not os.path.exists(w_path):
        logger.warning(f"Weather file {w_path} not found.")
        return None
        
    df = spark.read.csv(w_path, header=True)
    df = df.withColumn("ts", F.to_timestamp(F.col("timestamp")))
    df = df.withColumn("airTemperature", F.col("airTemperature").cast(DoubleType()))
    
    # Calculate relative humidity if not present but dewTemperature is present
    if "rel_humidity" in df.columns:
        df = df.withColumn("rel_humidity", F.col("rel_humidity").cast(DoubleType()))
    elif "dewTemperature" in df.columns:
        df = df.withColumn("dewTemperature", F.col("dewTemperature").cast(DoubleType()))
        # Magnus-Tetens formula: RH = 100 * exp((17.625 * Tdew)/(243.04 + Tdew) - (17.625 * Tair)/(243.04 + Tair))
        t_air = F.col("airTemperature")
        t_dew = F.col("dewTemperature")
        num_dew = 17.625 * t_dew / (243.04 + t_dew)
        num_air = 17.625 * t_air / (243.04 + t_air)
        calc_rh = 100.0 * F.exp(num_dew - num_air)
        # Clamp to [0.0, 100.0]
        clamped_rh = F.when(calc_rh > 100.0, 100.0).when(calc_rh < 0.0, 0.0).otherwise(calc_rh)
        df = df.withColumn("rel_humidity", F.when(t_dew.isNull() | t_air.isNull(), F.lit(50.0)).otherwise(clamped_rh))
    else:
        df = df.withColumn("rel_humidity", F.lit(50.0).cast(DoubleType()))
        
    weather_clean = df.select(
        F.col("site_id").cast(StringType()),
        F.col("ts").cast(TimestampType()),
        F.col("airTemperature"),
        F.col("rel_humidity")
    ).dropDuplicates(["site_id", "ts"])
    
    out_path = os.path.join(lake_dir, "weather_clean.parquet")
    weather_clean.write.mode("overwrite").parquet(out_path)
    count = weather_clean.count()
    logger.info(f"Weather clean saved to {out_path}: {count} records.")
    return weather_clean

def process_meter_file(spark, meter_name, cfg, raw_dir="data/raw", lake_dir="data/lake", target_ids=None):
    """
    E2 - E8: Unpivot wide CSV, standardize, validate, deduplicate,
    and write to partitioned Parquet lake.
    """
    csv_path = os.path.join(raw_dir, cfg["file"])
    if not os.path.exists(csv_path):
        logger.warning(f"File {csv_path} does not exist. Skipping.")
        return 0, 0
        
    logger.info(f"Processing meter '{meter_name}' from {csv_path}...")
    df = spark.read.csv(csv_path, header=True)
    
    # E2: Identify building columns to unpivot
    cols = df.columns
    building_cols = [c for c in cols if c != "timestamp"]
    
    # Optimization: Filter down to target building columns before stack/unpivot!
    if target_ids:
        building_cols = [c for c in building_cols if c in target_ids]
        
    if not building_cols:
        logger.warning(f"No matching building columns found in {csv_path}.")
        return 0, 0
        
    logger.info(f"Unpivoting {len(building_cols)} building columns for {meter_name}...")
    
    # Select only timestamp + target building columns
    filtered_df = df.select(["timestamp"] + building_cols)
    
    # Unpivot wide columns to (timestamp, building_id, reading)
    k = len(building_cols)
    stack_args = ", ".join([f"'{c}', `{c}`" for c in building_cols])
    unpivot_expr = f"stack({k}, {stack_args}) as (building_id, reading)"
    
    unpivoted_df = filtered_df.select(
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
    # Rejects: negative readings or null timestamps or null building_id or null reading
    valid_cond = (F.col("reading") >= 0.0) & F.col("reading").isNotNull() & F.col("ts").isNotNull()
    valid_df = standard_df.filter(valid_cond)
    rejects_df = standard_df.filter(~valid_cond).withColumn("reject_reason", F.lit("NEGATIVE_OR_NULL"))
    
    # Save rejects if any
    rejects_count = rejects_df.count()
    if rejects_count > 0:
        reject_path = os.path.join(lake_dir, "rejects", meter_name)
        os.makedirs(reject_path, exist_ok=True)
        rejects_df.write.mode("append").parquet(reject_path)
        logger.warning(f"Recorded {rejects_count} rejected rows for {meter_name}.")
        
    # E6: Deduplicate on building_id + meter_type + ts
    deduped_df = valid_df.dropDuplicates(["building_id", "meter_type", "ts"])
    
    # E8: sortWithinPartitions and write partitioned Parquet
    lake_path = os.path.join(lake_dir, "clean_long")
    os.makedirs(lake_path, exist_ok=True)
    
    deduped_df.sortWithinPartitions("ts") \
        .write \
        .mode("append") \
        .partitionBy("meter_type", "year", "month") \
        .parquet(lake_path)
        
    valid_count = deduped_df.count()
    logger.info(f"Finished {meter_name}: {valid_count} clean rows written to {lake_path}.")
    return valid_count, rejects_count

def run_batch_etl(use_real=False):
    if use_real:
        raw_dir = "data/real_raw"
        lake_dir = "data/real_lake"
        target_ids = load_target_building_ids()
        logger.info(f"Targeting REAL BDG2 data ({len(target_ids)} buildings in subset).")
    else:
        raw_dir = "data/raw"
        lake_dir = "data/lake"
        target_ids = None
        logger.info("Targeting MOCK data.")
        
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    logger.info(f"=== GridSense Batch ETL Pipeline Started (Raw: {raw_dir}, Lake: {lake_dir}) ===")
    
    # E1 Profile
    profile_raw_data(spark, raw_dir=raw_dir, lake_dir=lake_dir, target_ids=target_ids)
    
    # Clean Reference Data
    clean_metadata(spark, raw_dir=raw_dir, lake_dir=lake_dir, target_ids=target_ids)
    clean_weather(spark, raw_dir=raw_dir, lake_dir=lake_dir)
    
    # E2 - E8: Process all 8 meter types
    total_valid = 0
    total_rejects = 0
    
    for meter_name, cfg in METER_CONFIGS.items():
        v, r = process_meter_file(spark, meter_name, cfg, raw_dir=raw_dir, lake_dir=lake_dir, target_ids=target_ids)
        total_valid += v
        total_rejects += r
        
    logger.info(f"=== ETL Complete ===")
    logger.info(f"Total clean rows written: {total_valid}")
    logger.info(f"Total rejected rows: {total_rejects}")
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GridSense Batch ETL")
    parser.add_argument("--real", action="store_true", help="Run ETL on real BDG2 downloaded data in data/real_raw")
    args = parser.parse_args()
    run_batch_etl(use_real=args.real)

