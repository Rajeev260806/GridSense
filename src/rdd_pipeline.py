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

def run_rdd_demonstration():
    """
    Demonstrates Spark Core RDD Transformations and Actions (§13.1 & Lab Package).
    Covers:
      - Transformations: textFile, filter, map, flatMap, reduceByKey, 
                         aggregateByKey, sortBy, distinct, join, broadcast.
      - Actions: count, collect, take, reduce, takeOrdered.
      - Optimization: cache, accumulator, toDebugString (DAG lineage).
    """
    spark = SparkSession.builder \
        .appName("GridSense-RDD-Analysis") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .getOrCreate()
        
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    logger.info("=== Starting PySpark Core RDD Pipeline Demonstration ===")
    
    # 1. Accumulator for tracking corrupted / zero lines
    zero_counter = sc.accumulator(0)
    
    # 2. textFile (Read raw electricity CSV as unparsed text lines)
    raw_lines = sc.textFile("data/raw/electricity.csv")
    total_lines = raw_lines.count()  # ACTION: count
    logger.info(f"1. textFile: Loaded {total_lines} raw text lines from electricity.csv")
    
    # Header line
    header = raw_lines.first()  # ACTION: first
    logger.info(f"Header: {header}")
    
    # 3. filter (Filter out header line)
    data_lines = raw_lines.filter(lambda line: line != header and len(line.strip()) > 0)
    
    # 4. map (Parse timestamp, building_1 reading, building_2 reading)
    # Line format: timestamp, building_1_val, building_2_val
    def parse_line(line):
        parts = line.split(",")
        try:
            ts = parts[0]
            b1_val = float(parts[1])
            b2_val = float(parts[2])
            if b1_val == 0.0 or b2_val == 0.0:
                zero_counter.add(1)
            return (ts, b1_val, b2_val)
        except Exception:
            return None

    parsed_rdd = data_lines.map(parse_line).filter(lambda x: x is not None)
    
    # 5. cache (Persist intermediate parsed RDD in memory)
    parsed_rdd.cache()
    logger.info(f"2. cached RDD. Verified parsed records count: {parsed_rdd.count()}")
    
    # 6. flatMap (Flatten parsed tuples into unpivoted key-value pairs: (building_id, reading))
    def unpivot_readings(record):
        ts, b1_val, b2_val = record
        return [
            ("building_1", b1_val),
            ("building_2", b2_val)
        ]
        
    flat_readings = parsed_rdd.flatMap(unpivot_readings)
    logger.info(f"3. flatMap: First 2 unpivoted pairs: {flat_readings.take(2)}")  # ACTION: take
    
    # 7. reduceByKey (Compute total energy consumption per building)
    total_consumption = flat_readings.reduceByKey(lambda a, b: a + b)
    logger.info(f"4. reduceByKey (Total Consumption): {total_consumption.collect()}")  # ACTION: collect
    
    # 8. aggregateByKey (Compute sum and count in one pass to calculate mean without full lists)
    # Zero value: (0.0, 0)
    # SeqOp: (sum + val, count + 1)
    # CombOp: (sum1 + sum2, count1 + count2)
    agg_stats = flat_readings.aggregateByKey(
        (0.0, 0),
        lambda acc, val: (acc[0] + val, acc[1] + 1),
        lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1])
    ).mapValues(lambda sum_count: (round(sum_count[0], 2), sum_count[1], round(sum_count[0] / sum_count[1], 2)))
    
    logger.info(f"5. aggregateByKey (Sum, Count, Mean): {agg_stats.collect()}")
    
    # 9. distinct (Identify unique building IDs)
    unique_buildings = flat_readings.map(lambda kv: kv[0]).distinct()
    logger.info(f"6. distinct buildings: {unique_buildings.collect()}")
    
    # 10. sortBy & takeOrdered (Sort buildings by total energy consumption)
    sorted_buildings = total_consumption.sortBy(lambda kv: kv[1], ascending=False)
    logger.info(f"7. sortBy (Descending): {sorted_buildings.collect()}")
    top_building = total_consumption.takeOrdered(1, key=lambda kv: -kv[1])  # ACTION: takeOrdered
    logger.info(f"8. takeOrdered (Top 1): {top_building}")
    
    # 11. Broadcast Variable
    # Building multiplier tariff or site lookup table
    tariff_dict = {"building_1": 0.15, "building_2": 0.12}  # Dollars per kWh
    broadcast_tariff = sc.broadcast(tariff_dict)
    
    cost_rdd = total_consumption.map(lambda kv: (kv[0], round(kv[1] * broadcast_tariff.value.get(kv[0], 0.10), 2)))
    logger.info(f"9. broadcast variable joined cost calculation: {cost_rdd.collect()}")
    
    # 12. join (Join consumption RDD with metadata RDD)
    # Metadata RDD: (building_id, primaryspaceusage)
    metadata_rdd = sc.parallelize([
        ("building_1", "Office"),
        ("building_2", "Education")
    ])
    
    joined_rdd = total_consumption.join(metadata_rdd).map(
        lambda kv: (kv[0], {"usage": kv[1][1], "total_kwh": round(kv[1][0], 2)})
    )
    logger.info(f"10. join (with metadata): {joined_rdd.collect()}")
    
    # 13. reduce (ACTION: reduce total fleet energy consumption across all buildings)
    fleet_total = total_consumption.map(lambda kv: kv[1]).reduce(lambda a, b: a + b)
    logger.info(f"11. reduce action (Fleet Total kWh): {round(fleet_total, 2)}")
    
    # 14. Accumulator result
    logger.info(f"12. Accumulator (Zero readings flagged): {zero_counter.value}")
    
    # 15. toDebugString (Print RDD Lineage DAG)
    logger.info("13. RDD Lineage DAG (toDebugString):")
    print(joined_rdd.toDebugString().decode('utf-8'))
    
    spark.stop()
    logger.info("=== PySpark RDD Pipeline Executed Successfully ===")

if __name__ == "__main__":
    run_rdd_demonstration()
