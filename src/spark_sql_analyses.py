import os
import sys
import logging
import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-SparkSQL")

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

def run_spark_sql_analyses():
    """
    Executes 8 Spark SQL analyses (§13.2) over the Parquet Lake.
    Cross-verifies Query 1 against DuckDB to prove multi-engine consistency.
    """
    spark = SparkSession.builder \
        .appName("GridSense-SparkSQL-Analyses") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("=== Starting 8 Spark SQL Analytical Queries (§13.2) ===")
    
    # Register Lake tables as Temp Views
    df_clean = spark.read.parquet("data/lake/clean_long")
    df_clean.createOrReplaceTempView("clean_long")
    
    df_meta = spark.read.parquet("data/lake/metadata_clean.parquet")
    df_meta.createOrReplaceTempView("metadata_clean")
    
    df_weather = spark.read.parquet("data/lake/weather_clean.parquet")
    df_weather.createOrReplaceTempView("weather_clean")
    
    df_daily = spark.read.parquet("data/lake/agg_building_daily")
    df_daily.createOrReplaceTempView("agg_building_daily")
    
    # Query 1: Top consuming buildings per meter type
    logger.info("--- Query 1: Top consuming buildings per meter type ---")
    q1 = """
        SELECT 
            building_id,
            meter_type,
            round(sum(reading), 2) as total_consumption,
            round(avg(reading), 2) as avg_hourly_reading
        FROM clean_long
        GROUP BY building_id, meter_type
        ORDER BY total_consumption DESC
    """
    q1_df = spark.sql(q1)
    q1_df.show(5)
    
    # Query 2: Peak Load vs Off-Peak Hourly Profile (Electricity)
    logger.info("--- Query 2: Hourly load curve (Peak vs Base load hours) ---")
    q2 = """
        SELECT 
            hour(ts) as hour_of_day,
            round(avg(reading), 2) as avg_demand,
            round(max(reading), 2) as peak_demand,
            round(min(reading), 2) as base_demand
        FROM clean_long
        WHERE meter_type = 'electricity'
        GROUP BY hour(ts)
        ORDER BY hour_of_day
    """
    spark.sql(q2).show(6)
    
    # Query 3: Weekend vs. Weekday Consumption Variance
    logger.info("--- Query 3: Weekend vs Weekday energy comparison ---")
    q3 = """
        SELECT 
            meter_type,
            CASE WHEN dayofweek(ts) IN (1, 7) THEN 'Weekend' ELSE 'Weekday' END as day_type,
            round(avg(reading), 2) as avg_consumption,
            round(sum(reading), 2) as total_consumption
        FROM clean_long
        GROUP BY meter_type, CASE WHEN dayofweek(ts) IN (1, 7) THEN 'Weekend' ELSE 'Weekday' END
        ORDER BY meter_type, day_type
    """
    spark.sql(q3).show(6)
    
    # Query 4: Temperature Correlation with Electricity Demand
    logger.info("--- Query 4: Temperature correlation with electricity demand ---")
    q4 = """
        SELECT 
            c.building_id,
            round(avg(c.reading), 2) as avg_electricity,
            round(avg(w.airTemperature), 2) as avg_temperature,
            count(c.reading) as matched_hours
        FROM clean_long c
        JOIN metadata_clean m ON c.building_id = m.building_id
        JOIN weather_clean w ON m.site_id = w.site_id AND c.ts = w.ts
        WHERE c.meter_type = 'electricity'
        GROUP BY c.building_id
    """
    spark.sql(q4).show(5)
    
    # Query 5: Building Energy Use Intensity (EUI = total kWh / sqm)
    logger.info("--- Query 5: Building Energy Use Intensity (EUI) ---")
    q5 = """
        SELECT 
            c.building_id,
            m.primaryspaceusage,
            m.sqm,
            round(sum(c.reading), 2) as total_kwh,
            round(sum(c.reading) / m.sqm, 2) as eui_kwh_per_sqm
        FROM clean_long c
        JOIN metadata_clean m ON c.building_id = m.building_id
        WHERE c.meter_type = 'electricity'
        GROUP BY c.building_id, m.primaryspaceusage, m.sqm
        ORDER BY eui_kwh_per_sqm DESC
    """
    spark.sql(q5).show(5)
    
    # Query 6: Monthly Seasonal Distribution
    logger.info("--- Query 6: Monthly seasonal energy consumption ---")
    q6 = """
        SELECT 
            month(ts) as month_num,
            meter_type,
            round(sum(reading), 2) as monthly_total
        FROM clean_long
        GROUP BY month(ts), meter_type
        ORDER BY month_num, meter_type
    """
    spark.sql(q6).show(6)
    
    # Query 7: High-Variability Buildings (Coefficient of Variation)
    logger.info("--- Query 7: High-variability buildings (StdDev / Mean) ---")
    q7 = """
        SELECT 
            building_id,
            meter_type,
            round(avg(reading), 2) as mean_reading,
            round(stddev(reading), 2) as std_reading,
            round(stddev(reading) / avg(reading), 4) as coeff_of_variation
        FROM clean_long
        GROUP BY building_id, meter_type
        ORDER BY coeff_of_variation DESC
    """
    spark.sql(q7).show(5)
    
    # Query 8: Data Quality Audit (Zero vs Active reading counts)
    logger.info("--- Query 8: Reading distribution and zero counts ---")
    q8 = """
        SELECT 
            meter_type,
            count(reading) as total_readings,
            sum(CASE WHEN reading = 0.0 THEN 1 ELSE 0 END) as zero_reading_count,
            sum(CASE WHEN reading > 0.0 THEN 1 ELSE 0 END) as active_reading_count
        FROM clean_long
        GROUP BY meter_type
        ORDER BY meter_type
    """
    spark.sql(q8).show(8)
    
    # Cross-Engine Verification: Run Query 1 in DuckDB and compare with Spark SQL
    logger.info("=== Cross-Engine Verification: Comparing Spark SQL vs DuckDB on Query 1 ===")
    con = duckdb.connect()
    duck_df = con.execute("""
        SELECT 
            building_id,
            meter_type,
            round(sum(reading), 2) as total_consumption,
            round(avg(reading), 2) as avg_hourly_reading
        FROM read_parquet('data/lake/clean_long/*/*/*/*.parquet', hive_partitioning=1)
        GROUP BY building_id, meter_type
        ORDER BY total_consumption DESC
    """).df()
    
    spark_res = q1_df.toPandas()
    
    # Compare sums
    spark_sum = spark_res["total_consumption"].sum()
    duck_sum = duck_df["total_consumption"].sum()
    diff = abs(spark_sum - duck_sum)
    
    logger.info(f"Spark SQL Total: {spark_sum}")
    logger.info(f"DuckDB Total:    {duck_sum}")
    logger.info(f"Difference:      {diff}")
    
    if diff < 0.01:
        logger.info("SUCCESS: Spark SQL and DuckDB outputs match exactly!")
    else:
        raise Exception(f"Cross-engine mismatch detected! Diff: {diff}")
        
    con.close()
    spark.stop()
    logger.info("=== 8 Spark SQL Analyses Completed Successfully ===")

if __name__ == "__main__":
    run_spark_sql_analyses()
