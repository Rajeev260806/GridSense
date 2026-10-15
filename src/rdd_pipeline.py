import os
import sys
import logging
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GridSense-RDD")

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

def run_rdd_demonstration(lake_dir="data/real_lake", out_dir="results/spark_analytics"):
    """
    Demonstrates Spark Core RDD Transformations and Actions (§13.1 & Lab Package) on the Real Lake.
    Covers:
      - Transformations: textFile, filter, map, flatMap, reduceByKey, 
                         aggregateByKey, sortBy, distinct, join, broadcast.
      - Actions: count, first, collect, take, reduce, takeOrdered.
      - Optimization: cache, accumulator, toDebugString (DAG lineage).
    """
    os.makedirs(out_dir, exist_ok=True)
    out_file = os.path.join(out_dir, "rdd_primitives_output.txt")
    
    spark = SparkSession.builder \
        .appName("GridSense-RDD-Analysis") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
        
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    logger.info(f"=== Starting PySpark Core RDD Pipeline over Real Lake ({lake_dir}) ===")
    
    output_lines = []
    def log_and_record(msg):
        logger.info(msg)
        output_lines.append(msg)
        
    # 1. Accumulator for tracking zero-reading events
    zero_counter = sc.accumulator(0)
    
    # 2. textFile (Read real configuration text lines)
    raw_lines = sc.textFile("config/ml_subset_150_ids.txt")
    total_lines = raw_lines.count()  # ACTION: count
    first_bldg = raw_lines.first()   # ACTION: first
    log_and_record(f"1. textFile: Loaded {total_lines} building IDs from config/ml_subset_150_ids.txt (First: '{first_bldg}')")
    
    # 3. Read real Parquet lake electricity readings and convert to RDD
    elec_path = os.path.join(lake_dir, "clean_long", "meter_type=electricity")
    df_elec = spark.read.parquet(elec_path)
    elec_rdd = df_elec.rdd
    raw_reading_count = elec_rdd.count()
    log_and_record(f"2. Parquet to RDD: Loaded {raw_reading_count:,} electricity rows from {elec_path}")
    
    # 4. filter (Filter valid readings and record zero readings via Accumulator)
    def filter_and_accumulate(row):
        val = row.reading
        if val is None or val < 0.0:
            return False
        if val == 0.0:
            zero_counter.add(1)
        return True
        
    valid_rdd = elec_rdd.filter(filter_and_accumulate)
    
    # 5. map (Extract key-value pairs: (building_id, reading))
    pair_rdd = valid_rdd.map(lambda r: (str(r.building_id), float(r.reading)))
    
    # 6. cache (Persist intermediate parsed RDD in memory)
    pair_rdd.cache()
    cached_count = pair_rdd.count()
    log_and_record(f"3. cache & filter: Cached {cached_count:,} valid reading pairs in memory.")
    
    # 7. flatMap (Flatten readings into operational classification tags)
    def tag_reading(kv):
        bldg, val = kv
        tag = "Peak" if val > 100.0 else "Base"
        return [(bldg, tag), (tag, 1)]
        
    flat_tags = pair_rdd.flatMap(tag_reading)
    sample_tags = flat_tags.take(4)  # ACTION: take
    log_and_record(f"4. flatMap: First 4 tags: {sample_tags}")
    
    # 8. reduceByKey (Compute total electricity consumption per building across real lake)
    total_consumption = pair_rdd.reduceByKey(lambda a, b: a + b)
    distinct_buildings_count = total_consumption.count()
    log_and_record(f"5. reduceByKey: Computed total energy across {distinct_buildings_count} distinct buildings.")
    
    # 9. aggregateByKey (Compute sum and count in a single pass to calculate average without full lists)
    # Zero value: (0.0, 0)
    # SeqOp: (sum + val, count + 1)
    # CombOp: (sum1 + sum2, count1 + count2)
    agg_stats = pair_rdd.aggregateByKey(
        (0.0, 0),
        lambda acc, val: (acc[0] + val, acc[1] + 1),
        lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1])
    ).mapValues(lambda sc_tuple: (round(sc_tuple[0], 2), sc_tuple[1], round(sc_tuple[0] / sc_tuple[1], 2)))
    
    sample_agg = agg_stats.take(3)
    log_and_record(f"6. aggregateByKey (Sum, Count, Mean kWh): Sample 3: {sample_agg}")
    
    # 10. distinct (Unique buildings list)
    unique_bldgs = pair_rdd.map(lambda kv: kv[0]).distinct()
    log_and_record(f"7. distinct: Verified {unique_bldgs.count()} unique building series.")
    
    # 11. sortBy & takeOrdered (Rank top consuming buildings descending)
    top_5 = total_consumption.takeOrdered(5, key=lambda kv: -kv[1])  # ACTION: takeOrdered
    log_and_record(f"8. takeOrdered (Top 5 Consuming Buildings kWh): {top_5}")
    
    # 12. Broadcast Variable (Tariff lookup map)
    tariff_dict = {"Fox": 0.14, "Bull": 0.12, "Lamb": 0.15, "Default": 0.11}
    broadcast_tariff = sc.broadcast(tariff_dict)
    
    cost_rdd = total_consumption.map(
        lambda kv: (kv[0], round(kv[1] * broadcast_tariff.value.get(kv[0].split('_')[0], broadcast_tariff.value["Default"]), 2))
    )
    sample_costs = cost_rdd.take(3)
    log_and_record(f"9. broadcast variable joined cost calculation: Sample 3: {sample_costs}")
    
    # 13. join (Join total consumption RDD with real metadata RDD)
    meta_path = os.path.join(lake_dir, "metadata_clean.parquet")
    df_meta = spark.read.parquet(meta_path)
    meta_rdd = df_meta.rdd.map(lambda r: (str(r.building_id), str(r.primaryspaceusage)))
    
    joined_rdd = total_consumption.join(meta_rdd).map(
        lambda kv: (kv[0], {"usage": kv[1][1], "total_kwh": round(kv[1][0], 2)})
    )
    sample_joined = joined_rdd.take(3)
    log_and_record(f"10. join (with real metadata): Sample 3: {sample_joined}")
    
    # 14. reduce (ACTION: Fleet-wide total electricity consumption)
    fleet_total = total_consumption.map(lambda kv: kv[1]).reduce(lambda a, b: a + b)
    log_and_record(f"11. reduce action (Fleet Total Electricity kWh): {fleet_total:,.2f} kWh")
    
    # 15. Accumulator value
    log_and_record(f"12. Accumulator (Zero readings flagged): {zero_counter.value:,}")
    
    # 16. toDebugString (DAG Lineage)
    dag_str = joined_rdd.toDebugString().decode('utf-8')
    log_and_record("13. RDD Lineage DAG (toDebugString):")
    output_lines.append(dag_str)
    
    # Write to file
    with open(out_file, "w", encoding="utf-8") as f:
        f.write("# Spark Core RDD Transformations & Actions - Real Lake Execution\n\n")
        f.write("\n".join(output_lines))
        
    logger.info(f"RDD demonstration results saved to {out_file}")
    spark.stop()
    logger.info("=== PySpark RDD Pipeline Executed Successfully on Real Lake ===")
    return output_lines

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="GridSense RDD Pipeline Demonstration")
    parser.add_argument("--lake-dir", default="data/real_lake", help="Path to Parquet lake directory")
    parser.add_argument("--out-dir", default="results/spark_analytics", help="Path to save output")
    args = parser.parse_args()
    run_rdd_demonstration(lake_dir=args.lake_dir, out_dir=args.out_dir)
