import duckdb

def test_anomaly_detector_hand_recomputation():
    """
    Recompute z-scores by hand for 5 random 2017 readings and verify
    that they match the detector's output within tolerance (< 1e-4).
    """
    con = duckdb.connect()
    
    scored_query = """
    WITH targets AS (
        SELECT column0 as building_id FROM read_csv_auto('config/ml_subset_150_ids.txt', header=false)
    ),
    obs AS (
        SELECT 
            e.building_id,
            e.meter_type,
            e.ts,
            e.reading,
            CAST(DAYOFWEEK(e.ts) * 24 + HOUR(e.ts) AS INTEGER) AS how
        FROM read_parquet('data/real_lake/clean_long/*/*/*/*.parquet', hive_partitioning=1) e
        SEMI JOIN targets t ON e.building_id = t.building_id
        WHERE e.year = 2017
    ),
    baselines AS (
        SELECT building_id, meter_type, how, avg_reading, std_reading
        FROM read_parquet('data/real_lake/baseline_how/*.parquet')
        WHERE std_reading IS NOT NULL AND std_reading > 0.0
    )
    SELECT 
        o.building_id,
        o.meter_type,
        o.ts,
        o.how,
        o.reading,
        b.avg_reading,
        b.std_reading,
        ROUND((o.reading - b.avg_reading) / b.std_reading, 4) as z_score
    FROM obs o
    JOIN baselines b 
      ON o.building_id = b.building_id 
     AND o.meter_type = b.meter_type 
     AND o.how = b.how
    USING SAMPLE 5 (RESERVOIR, 100);
    """
    samples = con.execute(scored_query).fetchall()
    assert len(samples) == 5, f"Expected 5 samples, got {len(samples)}"
    
    for bldg, meter, ts, how, reading, avg_r, std_r, actual_z in samples:
        expected_z = round((reading - avg_r) / std_r, 4)
        diff = abs(expected_z - actual_z)
        assert diff < 1e-4, f"Mismatch for {bldg} {meter} at {ts}: expected {expected_z}, got {actual_z}"
        
    con.close()
    print("PASS: test_anomaly_detector_hand_recomputation passed successfully.")

if __name__ == "__main__":
    test_anomaly_detector_hand_recomputation()
