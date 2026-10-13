import json
import random
import time
import duckdb
import pandas as pd
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NAME = "energy_readings"

def get_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode('utf-8') if isinstance(k, str) else k,
        value_serializer=lambda v: v.encode('utf-8') if isinstance(v, str) else json.dumps(v).encode('utf-8'),
        acks=1
    )

def run_phase3_producer(max_events: int = 150, fault_rate: float = 0.05, seed: int = 42, tick_delay: float = 0.01):
    """
    Member B Producer Replay:
    - Reads real 2017 electricity readings from the Parquet lake chronologically.
    - Injects seeded streaming faults (corrupt JSON, negative values, nulls, duplicates).
    """
    random.seed(seed)
    con = duckdb.connect()
    
    # Read chronological 2017 electricity readings from lake
    print(f"Loading 2017 electricity readings from Parquet lake...")
    df = con.execute("""
        SELECT 
            building_id,
            meter_type,
            ts,
            reading
        FROM read_parquet('data/lake/clean_long/meter_type=electricity/year=2017/*/*.parquet', hive_partitioning=1)
        ORDER BY ts ASC
        LIMIT 200;
    """).df()
    con.close()
    
    df = df.head(max_events)
    producer = get_kafka_producer()
    print(f"Replaying {len(df)} events to topic '{TOPIC_NAME}' with fault injection (rate={fault_rate})...")
    
    sent_total = 0
    injected_faults = 0
    duplicate_queue = []
    
    for idx, row in df.iterrows():
        building_id = str(row['building_id'])
        meter_type = str(row['meter_type'])
        ts_str = pd.Timestamp(row['ts']).isoformat() + "Z"
        reading = float(row['reading'])
        event_id = f"{meter_type}|{building_id}|{ts_str}"
        
        # Decide if fault injection triggers
        is_fault = (random.random() < fault_rate)
        
        if is_fault:
            injected_faults += 1
            fault_type = random.choice(["corrupt_json", "negative_val", "missing_ts", "null_reading"])
            
            if fault_type == "corrupt_json":
                # Malformed JSON payload
                bad_payload = f'{{"event_id": "{event_id}", "building_id": "{building_id}", "reading": BAD_JSON_SYNTAX}}'
                producer.send(TOPIC_NAME, key=building_id, value=bad_payload)
            elif fault_type == "negative_val":
                payload = {
                    "event_id": event_id,
                    "building_id": building_id,
                    "meter_type": meter_type,
                    "ts": ts_str,
                    "reading": -88.5
                }
                producer.send(TOPIC_NAME, key=building_id, value=payload)
            elif fault_type == "missing_ts":
                payload = {
                    "event_id": event_id,
                    "building_id": building_id,
                    "meter_type": meter_type,
                    "ts": None,
                    "reading": reading
                }
                producer.send(TOPIC_NAME, key=building_id, value=payload)
            elif fault_type == "null_reading":
                payload = {
                    "event_id": event_id,
                    "building_id": building_id,
                    "meter_type": meter_type,
                    "ts": ts_str,
                    "reading": None
                }
                producer.send(TOPIC_NAME, key=building_id, value=payload)
        else:
            # Valid event
            payload = {
                "event_id": event_id,
                "building_id": building_id,
                "meter_type": meter_type,
                "ts": ts_str,
                "reading": reading
            }
            producer.send(TOPIC_NAME, key=building_id, value=payload)
            
            # 5% chance of generating a simulated duplicate later
            if random.random() < 0.05 and len(duplicate_queue) < 5:
                duplicate_queue.append((building_id, payload))
                
        sent_total += 1
        
        # Send queued duplicates
        if duplicate_queue and random.random() < 0.2:
            dup_k, dup_v = duplicate_queue.pop(0)
            producer.send(TOPIC_NAME, key=dup_k, value=dup_v)
            sent_total += 1
            
        if tick_delay > 0:
            time.sleep(tick_delay)
            
    producer.flush()
    producer.close()
    print(f"SUCCESS: Sent {sent_total} events (including {injected_faults} injected faults).")
    return sent_total, injected_faults

if __name__ == "__main__":
    run_phase3_producer(max_events=120)
