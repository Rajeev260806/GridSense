import os
import sys
import time
import argparse
import duckdb

def detect_anomalies(threshold=13.0, save_alerts=True, run_test=True):
    print(f"=== GridSense Phase 4: Q3 Z-Score Anomaly Detector (2017 Evaluation, Default Threshold |z| >= {threshold}) ===")
    t_start = time.time()
    
    con = duckdb.connect()
    
    # 1. 2017 Reading Reconciliation (150 buildings)
    print("\n[Step 1] Reconciling 2017 Meter Reading Counts (150 Forecasting Buildings)...")
    reconciliation_query = """
    WITH targets AS (
        SELECT column0 as building_id FROM read_csv_auto('config/ml_subset_150_ids.txt', header=false)
    ),
    obs AS (
        SELECT 
            e.building_id,
            e.meter_type,
            e.ts,
            e.reading,
            e.unit,
            CAST(DAYOFWEEK(e.ts) * 24 + HOUR(e.ts) AS INTEGER) AS how,
            e.year
        FROM read_parquet('data/real_lake/clean_long/*/*/*/*.parquet', hive_partitioning=1) e
        SEMI JOIN targets t ON e.building_id = t.building_id
        WHERE e.year = 2017
    ),
    base_all AS (
        SELECT building_id, meter_type, how, avg_reading, std_reading
        FROM read_parquet('data/real_lake/baseline_how/*.parquet')
    )
    SELECT 
        o.meter_type,
        count(*) as total_readings,
        count(CASE WHEN b.how IS NULL THEN 1 END) as no_baseline_row,
        count(CASE WHEN b.how IS NOT NULL AND (b.std_reading IS NULL OR b.std_reading = 0.0) THEN 1 END) as zero_or_null_std,
        count(CASE WHEN b.how IS NOT NULL AND b.std_reading > 0.0 THEN 1 END) as evaluated
    FROM obs o
    LEFT JOIN base_all b 
      ON o.building_id = b.building_id 
     AND o.meter_type = b.meter_type 
     AND o.how = b.how
    GROUP BY o.meter_type
    ORDER BY total_readings DESC;
    """
    reconciliation_df = con.execute(reconciliation_query).df()
    print(reconciliation_df.to_string(index=False))
    
    total_obs = reconciliation_df['total_readings'].sum()
    no_base = reconciliation_df['no_baseline_row'].sum()
    zero_std = reconciliation_df['zero_or_null_std'].sum()
    eval_count = reconciliation_df['evaluated'].sum()
    
    print("\nReconciliation Totals (2017):")
    print(f"  Total Clean Readings : {total_obs:,}")
    print(f"  No Baseline Row      : {no_base:,} (Peacock secondary meters starting in 2017)")
    print(f"  Zero / Null Std      : {zero_std:,} (inactive/flatlined slots in 2016)")
    print(f"  Evaluated Readings   : {eval_count:,}")
    assert total_obs == no_base + zero_std + eval_count, "Reconciliation mismatch!"
    print(f"  Verification         : {no_base:,} + {zero_std:,} + {eval_count:,} = {total_obs:,} (EXACT MATCH)")

    # 2. Score 2017 observations
    print(f"\n[Step 2] Scoring 2017 Observations against 2016 baseline_how (Threshold |z| >= {threshold})...")
    scored_query = f"""
    CREATE TEMP TABLE scored_2017 AS
    WITH targets AS (
        SELECT column0 as building_id FROM read_csv_auto('config/ml_subset_150_ids.txt', header=false)
    ),
    obs AS (
        SELECT 
            e.building_id,
            e.meter_type,
            e.ts,
            e.reading,
            e.unit,
            CAST(DAYOFWEEK(e.ts) * 24 + HOUR(e.ts) AS INTEGER) AS how,
            e.year
        FROM read_parquet('data/real_lake/clean_long/*/*/*/*.parquet', hive_partitioning=1) e
        SEMI JOIN targets t ON e.building_id = t.building_id
        WHERE e.year = 2017
    ),
    baselines AS (
        SELECT 
            building_id,
            meter_type,
            how,
            avg_reading,
            std_reading
        FROM read_parquet('data/real_lake/baseline_how/*.parquet')
        WHERE std_reading IS NOT NULL AND std_reading > 0.0
    )
    SELECT 
        o.building_id,
        o.meter_type,
        o.ts,
        o.year,
        o.how,
        o.reading,
        o.unit,
        b.avg_reading,
        b.std_reading,
        ROUND((o.reading - b.avg_reading) / b.std_reading, 4) as z_score,
        abs(ROUND((o.reading - b.avg_reading) / b.std_reading, 4)) as abs_z,
        CASE 
            WHEN (o.reading - b.avg_reading) / b.std_reading >= {threshold} THEN 'HIGH_CONSUMPTION_SPIKE'
            WHEN (o.reading - b.avg_reading) / b.std_reading <= -{threshold} THEN 'UNEXPECTED_LOW_DROP'
            ELSE 'NORMAL'
        END as alert_type
    FROM obs o
    JOIN baselines b 
      ON o.building_id = b.building_id 
     AND o.meter_type = b.meter_type 
     AND o.how = b.how;
    """
    con.execute(scored_query)
    
    # 3. Alert rates across multiple thresholds |z| = 3, 4, 5, 6, 13
    print("\n[Step 3] Sensitivity Analysis: 2017 Alert Counts and Rates Across Thresholds |z|:")
    thresh_df = con.execute("""
    SELECT 
        thresh as threshold,
        count(CASE WHEN abs_z >= thresh THEN 1 END) as alert_count,
        count(*) as total_evaluated,
        ROUND(count(CASE WHEN abs_z >= thresh THEN 1 END) * 100.0 / count(*), 3) as alert_rate_pct
    FROM scored_2017, (VALUES (3.0), (4.0), (5.0), (6.0), (13.0)) as t(thresh)
    GROUP BY thresh
    ORDER BY thresh;
    """).df()
    print(thresh_df.to_string(index=False))
    
    # 4. Top 10 buildings by alert count at default threshold (|z| >= threshold)
    print(f"\n[Step 4] Top 10 Buildings by Alert Count in 2017 (at |z| >= {threshold}):")
    top10_df = con.execute(f"""
    SELECT 
        building_id,
        count(CASE WHEN abs_z >= {threshold} THEN 1 END) as alert_count,
        count(*) as total_readings,
        ROUND(count(CASE WHEN abs_z >= {threshold} THEN 1 END) * 100.0 / count(*), 2) as alert_rate_pct
    FROM scored_2017
    GROUP BY building_id
    ORDER BY alert_count DESC
    LIMIT 10;
    """).df()
    print(top10_df.to_string(index=False))

    # 5. Breakdown by meter type at default threshold
    print(f"\n[Step 5] 2017 Anomaly Breakdown by Meter Type (at |z| >= {threshold}):")
    meter_df = con.execute(f"""
    SELECT 
        meter_type,
        count(*) as evaluated_readings,
        count(CASE WHEN alert_type != 'NORMAL' THEN 1 END) as total_alerts,
        count(CASE WHEN alert_type = 'HIGH_CONSUMPTION_SPIKE' THEN 1 END) as high_spikes,
        count(CASE WHEN alert_type = 'UNEXPECTED_LOW_DROP' THEN 1 END) as low_drops,
        ROUND(count(CASE WHEN alert_type != 'NORMAL' THEN 1 END) * 100.0 / count(*), 3) as alert_rate_pct
    FROM scored_2017
    GROUP BY meter_type
    ORDER BY evaluated_readings DESC;
    """).df()
    print(meter_df.to_string(index=False))

    # 6. Hand-recomputation verification test
    if run_test:
        print("\n[Step 6] Running Verification: Hand Recomputation for 5 Random Readings...")
        sample_rows = con.execute("""
        SELECT building_id, meter_type, ts, how, reading, avg_reading, std_reading, z_score
        FROM scored_2017
        USING SAMPLE 5 (RESERVOIR, 42)
        """).fetchall()
        
        for idx, (bldg, meter, ts, how, reading, avg_r, std_r, actual_z) in enumerate(sample_rows, 1):
            expected_z = round((reading - avg_r) / std_r, 4)
            diff = abs(expected_z - actual_z)
            print(f"  Sample {idx}: {bldg} ({meter}) at {ts} | how={how}")
            print(f"    Reading={reading:.4f}, Baseline avg={avg_r:.4f}, std={std_r:.4f}")
            print(f"    Expected z = ({reading:.4f} - {avg_r:.4f}) / {std_r:.4f} = {expected_z:.4f} | Actual z = {actual_z:.4f}")
            assert diff < 1e-4, f"Mismatch in z-score recomputation! Expected {expected_z}, got {actual_z}"
        print("  PASS: All 5 random samples match exact hand-recomputed z-scores within tolerance (< 1e-4).")

    # 7. Persist alerts partition
    if save_alerts:
        out_dir = "data/real_lake/alerts_history"
        os.makedirs(out_dir, exist_ok=True)
        print(f"\n[Step 7] Persisting 2017 Anomaly Alerts (|z| >= {threshold}) to {out_dir}...")
        con.execute(f"""
        COPY (
            SELECT 
                building_id,
                meter_type,
                ts,
                year,
                reading,
                unit,
                avg_reading,
                std_reading,
                z_score,
                alert_type
            FROM scored_2017 
            WHERE alert_type != 'NORMAL'
        ) TO '{out_dir}' (FORMAT PARQUET, COMPRESSION SNAPPY, PARTITION_BY (meter_type, year), OVERWRITE_OR_IGNORE 1);
        """)
        alerts_saved = con.execute(f"SELECT count(*) FROM scored_2017 WHERE alert_type != 'NORMAL'").fetchone()[0]
        print(f"  Successfully saved {alerts_saved:,} alerts to {out_dir} partitioned by (meter_type, year).")

    con.close()
    print(f"\n=== Q3 Anomaly Detector Batch Run Completed in {time.time() - t_start:.2f}s ===")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GridSense Phase 4 Q3 Anomaly Detector (Batch Job)")
    parser.add_argument("--threshold", type=float, default=13.0, help="Z-score threshold for anomaly alerts (default: 13.0, flags ~1% of readings)")
    parser.add_argument("--no-save", action="store_true", help="Do not save alert parquet files")
    args = parser.parse_args()
    detect_anomalies(threshold=args.threshold, save_alerts=not args.no_save)
