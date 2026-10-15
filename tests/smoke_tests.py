import os
import sys
import time
import duckdb

# Ensure local JDK 11 and Hadoop winutils are discovered on Windows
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

# Ensure PySpark workers use the active virtualenv Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def run_tests():
    print("--- Running P0 Smoke Tests ---")
    
    # Test 1
    print("\nTest 1: Clone BDG2, list files")
    files = os.listdir('data/raw')
    expected = ['electricity.csv', 'chilledwater.csv', 'steam.csv', 'hotwater.csv', 'gas.csv', 'water.csv', 'irrigation.csv', 'solar.csv', 'weather.csv', 'metadata.csv']
    missing = [f for f in expected if f not in files]
    if not missing:
        print("SUCCESS Pass: All 8 meter files, weather, and metadata present.")
    else:
        print(f"FAIL Fail: Missing {missing}")

    # Test 2
    print("\nTest 2: Spark reads one wide meter CSV")
    from pyspark.sql import SparkSession
    import logging
    logging.getLogger("py4j").setLevel(logging.ERROR)
    
    # We will submit spark with the kafka package
    # In a real environment, you might need to set up spark-submit or use the package directly
    try:
        spark = SparkSession.builder \
            .appName("SmokeTest") \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        
        df = spark.read.csv("data/raw/electricity.csv", header=True)
        count = df.count()
        if count == 17544:
            print("SUCCESS Pass: Spark read CSV, Row count = 17,544.")
        else:
            print(f"FAIL Fail: Row count is {count}, expected 17544.")
    except Exception as e:
        print(f"FAIL Fail: Spark error - {e}")

    # Test 3
    print("\nTest 3: Kafka produce/consume 10 msgs")
    try:
        from kafka import KafkaProducer, KafkaConsumer
        import json
        
        producer = KafkaProducer(bootstrap_servers='localhost:9092', value_serializer=lambda v: json.dumps(v).encode('utf-8'))
        for i in range(10):
            producer.send('test_topic', {'msg_num': i})
        producer.flush()
        
        consumer = KafkaConsumer('test_topic', bootstrap_servers='localhost:9092', auto_offset_reset='earliest', consumer_timeout_ms=5000)
        messages = []
        for msg in consumer:
            messages.append(json.loads(msg.value))
            if len(messages) >= 10:
                break
        if len(messages) == 10:
            print("SUCCESS Pass: Kafka broker started, 10 messages produced and consumed.")
        else:
            print(f"FAIL Fail: Consumed {len(messages)} messages, expected 10.")
    except Exception as e:
        print(f"FAIL Fail: Kafka error - {e}. Is Kafka running?")

    # Test 4 & 6 Note (Skipped in synchronous runner to prevent blocking)
    print("\nTest 4: Spark readStream from Kafka to console (SKIPPED in sync runner; covered in src/streaming_skeleton.py)")
    
    # Test 5
    print("\nTest 5: HBase standalone + Thrift; happybase create/put/get")
    try:
        import happybase
        connection = happybase.Connection('localhost', port=9090)
        tables = connection.tables()
        if b'test_table' not in tables:
            connection.create_table('test_table', {'cf1': dict()})
        table = connection.table('test_table')
        table.put(b'row1', {b'cf1:col1': b'value1'})
        row = table.row(b'row1')
        if row[b'cf1:col1'] == b'value1':
            print("SUCCESS Pass: HBase row read back successfully.")
        else:
            print("FAIL Fail: HBase row mismatch.")
    except Exception as e:
        print(f"FAIL Fail: HBase error - {e}. Is HBase running via Thrift on 9090?")

    print("\nTest 6: foreachBatch writes 100 rows to HBase (SKIPPED in sync runner; covered in tests/test_stream_to_hbase.py & tests/test_phase3_member_b.py)")

    # Test 7
    print("\nTest 7: DuckDB reads a Spark-written Parquet")
    try:
        # Write dummy parquet using spark
        dummy_df = spark.createDataFrame([(1, 'a'), (2, 'b')], ['id', 'val'])
        dummy_df.write.mode("overwrite").parquet("data/raw/dummy.parquet")
        
        # Read with duckdb
        res = duckdb.query("SELECT count(*) FROM 'data/raw/dummy.parquet/*.parquet'").fetchone()
        if res[0] == 2:
            print("SUCCESS Pass: DuckDB successfully read the Parquet file.")
        else:
            print(f"FAIL Fail: DuckDB row count mismatch. Expected 2, got {res[0]}")
    except Exception as e:
        print(f"FAIL Fail: DuckDB error - {e}")

    # Streamlit instructions
    print("\nTest 8: Streamlit page")
    print("To test Streamlit, run: `streamlit run tests/app.py`")

if __name__ == "__main__":
    run_tests()
