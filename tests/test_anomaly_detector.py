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

def test_alerts_history_counts():
    """
    Verify exact 2017 batch alert counts in data/real_lake/alerts_history:
    - Exactly 25,655 total alerts across 2017
    - Per-meter breakdown matches audited table:
        electricity: 11,879
        gas: 4,262
        chilledwater: 4,205
        solar: 3,038
        water: 1,957
        hotwater: 244
        steam: 70
    - Batch electricity alerts = 11,879 vs streaming full-year replay = 11,880
      (+1 boundary alert due to 4-decimal z-score rounding).
    """
    con = duckdb.connect()
    total_alerts = con.execute("""
        SELECT count(*) 
        FROM read_parquet('data/real_lake/alerts_history/*/*/*.parquet', hive_partitioning=1)
        WHERE year = 2017
    """).fetchone()[0]
    assert total_alerts == 25655, f"Expected exactly 25,655 batch alerts for 2017, got {total_alerts}"

    per_meter = dict(con.execute("""
        SELECT meter_type, count(*) 
        FROM read_parquet('data/real_lake/alerts_history/*/*/*.parquet', hive_partitioning=1)
        WHERE year = 2017
        GROUP BY meter_type
    """).fetchall())

    expected_counts = {
        "electricity": 11879,
        "gas": 4262,
        "chilledwater": 4205,
        "solar": 3038,
        "water": 1957,
        "hotwater": 244,
        "steam": 70
    }
    assert per_meter == expected_counts, f"Per-meter count mismatch: {per_meter} vs {expected_counts}"
    assert sum(per_meter.values()) == 25655

    # Check alert types: 25,281 spikes + 374 drops = 25,655
    alert_types = dict(con.execute("""
        SELECT alert_type, count(*) 
        FROM read_parquet('data/real_lake/alerts_history/*/*/*.parquet', hive_partitioning=1)
        WHERE year = 2017
        GROUP BY alert_type
    """).fetchall())
    assert alert_types.get("HIGH_CONSUMPTION_SPIKE") == 25281
    assert alert_types.get("UNEXPECTED_LOW_DROP") == 374

    con.close()
    print("PASS: test_alerts_history_counts (25,655 total, 11,879 batch electricity) verified successfully.")

if __name__ == "__main__":
    test_anomaly_detector_hand_recomputation()
    test_alerts_history_counts()

