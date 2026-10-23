import os
import json
import time
import random
import duckdb
import pandas as pd
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NAME = "energy_readings"

def run_phase5_producer(start_date="2017-06-05", end_date="2017-06-11", full_year=False, seed=42):
    if full_year:
        print("=== GridSense Phase 5 Producer Replay: FULL YEAR 2017 ===")
    else:
        print(f"=== GridSense Phase 5 Producer Replay: {start_date} to {end_date} ===")
    random.seed(seed)
    
    con = duckdb.connect()
    
    # 1. Load clean 2017 electricity data for the 150 ML forecasting buildings
    if full_year or (start_date == "2017-01-01" and end_date == "2017-12-31"):
        print("Loading full year 2017 electricity data (all 1,217,683 partition rows across 150 buildings)...")
        query = """
        WITH targets AS (
            SELECT column0 as building_id FROM read_csv_auto('config/ml_subset_150_ids.txt', header=false)
        )
        SELECT 
            e.building_id,
            e.meter_type,
            e.ts,
            e.reading
        FROM read_parquet('data/real_lake/clean_long/meter_type=electricity/year=2017/*/*.parquet', hive_partitioning=1) e
        SEMI JOIN targets t ON e.building_id = t.building_id
        ORDER BY e.ts ASC, e.building_id ASC;
        """
    else:
        print(f"Loading electricity readings from data/real_lake/clean_long/ for {start_date} to {end_date}...")
        query = f"""
        WITH targets AS (
            SELECT column0 as building_id FROM read_csv_auto('config/ml_subset_150_ids.txt', header=false)
        )
        SELECT 
            e.building_id,
            e.meter_type,
            e.ts,
            e.reading
        FROM read_parquet('data/real_lake/clean_long/meter_type=electricity/year=2017/*/*.parquet', hive_partitioning=1) e
        SEMI JOIN targets t ON e.building_id = t.building_id
        WHERE e.ts >= TIMESTAMP '{start_date} 00:00:00' AND e.ts <= TIMESTAMP '{end_date} 23:59:59'
        ORDER BY e.ts ASC, e.building_id ASC;
        """
    df = con.execute(query).df()
    con.close()
    
    total_clean = len(df)
    active_bldgs = df['building_id'].nunique()
    print(f"Loaded {total_clean:,} clean readings across {active_bldgs} active buildings.")
    
    # 2. Setup Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode('utf-8') if isinstance(k, str) else k,
        value_serializer=lambda v: v.encode('utf-8') if isinstance(v, str) else json.dumps(v).encode('utf-8'),
        acks=1,
        batch_size=65536,
        linger_ms=5
    )
    
    # 3. Seeded Fault Indices:
    # Scale proportionally for 1 year vs 1 month vs 1 week
    if total_clean > 500000:
        n_corrupt, n_neg, n_null, n_nots = 100, 100, 100, 100  # 400 total invalid / dead-letter
        n_dups, n_late = 200, 100
    elif total_clean > 50000:
        n_corrupt, n_neg, n_null, n_nots = 20, 20, 20, 20     # 80 total invalid / dead-letter
        n_dups, n_late = 40, 20
    else:
        n_corrupt, n_neg, n_null, n_nots = 5, 5, 5, 5         # 20 total invalid / dead-letter
        n_dups, n_late = 10, 5
        
    step = total_clean // 6
    fault_indices_corrupt = set(random.sample(range(0, step), n_corrupt))
    fault_indices_neg = set(random.sample(range(step, 2 * step), n_neg))
    fault_indices_null = set(random.sample(range(2 * step, 3 * step), n_null))
    fault_indices_nots = set(random.sample(range(3 * step, 4 * step), n_nots))
    duplicate_indices = set(random.sample(range(4 * step, 5 * step), n_dups))
    
    # Select late indices from hours >= 8 so subtracting 4h stays on the same calendar day
    eligible_late = [i for i, r in df.iterrows() if pd.Timestamp(r['ts']).hour >= 8 and (5 * step <= i < total_clean)]
    late_indices = set(random.sample(eligible_late, n_late))
    
    t_start = time.time()
    sent_count = 0
    injected_malformed = 0
    injected_duplicates = 0
    injected_late = 0
    
    print(f"Streaming events to topic '{TOPIC_NAME}'...")
    
    for idx, row in df.iterrows():
        building_id = str(row['building_id'])
        meter_type = str(row['meter_type'])
        ts_val = pd.Timestamp(row['ts'])
        ts_str = ts_val.isoformat() + "Z"
        reading = float(row['reading'])
        event_id = f"{meter_type}|{building_id}|{ts_str}"
        
        # Injected faults
        if idx in fault_indices_corrupt:
            # Corrupt JSON syntax
            bad_json = f'{{"event_id": "{event_id}", "building_id": "{building_id}", "reading": INVALID_JSON_SYNTAX}}'
            producer.send(TOPIC_NAME, key=building_id, value=bad_json)
            sent_count += 1
            injected_malformed += 1
            
        elif idx in fault_indices_neg:
            # Negative reading
            bad_event = {
                "event_id": f"neg_{event_id}",
                "building_id": building_id,
                "meter_type": meter_type,
                "ts": ts_str,
                "reading": -55.0
            }
            producer.send(TOPIC_NAME, key=building_id, value=bad_event)
            sent_count += 1
            injected_malformed += 1
            
        elif idx in fault_indices_null:
            # Null reading
            bad_event = {
                "event_id": f"null_{event_id}",
                "building_id": building_id,
                "meter_type": meter_type,
                "ts": ts_str,
                "reading": None
            }
            producer.send(TOPIC_NAME, key=building_id, value=bad_event)
            sent_count += 1
            injected_malformed += 1
            
        elif idx in fault_indices_nots:
            # Missing timestamp
            bad_event = {
                "event_id": f"nots_{event_id}",
                "building_id": building_id,
                "meter_type": meter_type,
                "ts": None,
                "reading": reading
            }
            producer.send(TOPIC_NAME, key=building_id, value=bad_event)
            sent_count += 1
            injected_malformed += 1
            
        # Send standard valid event
        valid_event = {
            "event_id": event_id,
            "building_id": building_id,
            "meter_type": meter_type,
            "ts": ts_str,
            "reading": reading
        }
        producer.send(TOPIC_NAME, key=building_id, value=valid_event)
        sent_count += 1
        
        # Duplicate injection (send identical valid event again)
        if idx in duplicate_indices:
            producer.send(TOPIC_NAME, key=building_id, value=valid_event)
            sent_count += 1
            injected_duplicates += 1
            
        # Late event injection (timestamp 4h late on same day, > 2h watermark)
        if idx in late_indices:
            late_ts = (ts_val - pd.Timedelta(hours=4)).isoformat() + "Z"
            late_event = {
                "event_id": f"late_{event_id}",
                "building_id": building_id,
                "meter_type": meter_type,
                "ts": late_ts,
                "reading": reading
            }
            producer.send(TOPIC_NAME, key=building_id, value=late_event)
            sent_count += 1
            injected_late += 1
            
    producer.flush()
    elapsed = time.time() - t_start
    throughput = sent_count / elapsed if elapsed > 0 else 0
    producer.close()
    
    print(f"\nProducer Replay Complete:")
    print(f"  Clean Lake Readings Sent  : {total_clean:,}")
    print(f"  Injected Malformed/Invalid: {injected_malformed}")
    print(f"  Injected Duplicates       : {injected_duplicates}")
    print(f"  Injected Late Events      : {injected_late}")
    print(f"  Total Messages Produced   : {sent_count:,}")
    print(f"  Elapsed Time              : {elapsed:.2f} seconds")
    print(f"  Producer Throughput       : {throughput:,.1f} events/sec")
    
    return {
        "total_clean": total_clean,
        "sent_count": sent_count,
        "injected_malformed": injected_malformed,
        "injected_duplicates": injected_duplicates,
        "injected_late": injected_late,
        "throughput": throughput,
        "elapsed": elapsed
    }

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="GridSense Phase 5 Kafka Replay Producer")
    parser.add_argument("--start", default="2017-06-05", help="Start date (YYYY-MM-DD)")
    parser.add_argument("--end", default="2017-06-11", help="End date (YYYY-MM-DD)")
    parser.add_argument("--month", action="store_true", help="Replay 1-month benchmark (June 1–30, 2017)")
    parser.add_argument("--year", "--full-year", dest="full_year", action="store_true", help="Replay full year 2017")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()
    
    start_date = args.start
    end_date = args.end
    if args.month:
        start_date = "2017-06-01"
        end_date = "2017-06-30"
        
    run_phase5_producer(start_date=start_date, end_date=end_date, full_year=args.full_year, seed=args.seed)

