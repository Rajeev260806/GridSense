import json
import time
import pandas as pd
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NAME = "energy_readings"

def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode('utf-8') if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks=1
    )

def replay_dataset(source_parquet_path: str = "data/dev/tiny_slice.parquet", max_events: int = 100, delay_seconds: float = 0.05):
    """
    Replays meter readings from Parquet to Kafka topic 'energy_readings'.
    Conforms to CONTRACT.md schema.
    """
    print(f"Loading readings from {source_parquet_path}...")
    df = pd.read_parquet(source_parquet_path)
    
    # If the slice is small, repeat it up to max_events so we can emit at least 100 events
    if len(df) < max_events:
        repeats = (max_events // len(df)) + 1
        df = pd.concat([df] * repeats, ignore_index=True)
        
    df = df.head(max_events)
    producer = create_producer()
    
    print(f"Starting replay of {len(df)} events to Kafka topic '{TOPIC_NAME}'...")
    sent_count = 0
    
    for idx, row in df.iterrows():
        ts_val = row['ts']
        if isinstance(ts_val, pd.Timestamp):
            ts_str = ts_val.isoformat() + "Z"
        else:
            ts_str = str(ts_val)
            
        building_id = str(row['building_id'])
        meter_type = str(row.get('meter_type', 'electricity'))
        reading = float(row['reading'])
        event_id = f"{meter_type}|{building_id}|{ts_str}"
        
        event = {
            "event_id": event_id,
            "building_id": building_id,
            "meter_type": meter_type,
            "ts": ts_str,
            "reading": reading
        }
        
        producer.send(TOPIC_NAME, key=building_id, value=event)
        sent_count += 1
        
        if delay_seconds > 0:
            time.sleep(delay_seconds)
            
    producer.flush()
    producer.close()
    print(f"SUCCESS: Replayed {sent_count} events to topic '{TOPIC_NAME}'.")
    return sent_count

if __name__ == "__main__":
    replay_dataset(max_events=100, delay_seconds=0.01)
