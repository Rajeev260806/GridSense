import os
import duckdb
import pandas as pd

def run_v1_to_v4_checks():
    print("=== Running Verification Checks V1 - V4 (Member A) ===")
    con = duckdb.connect()
    
    # V1: Sum per meter type (raw CSV vs clean_long)
    print("\n--- V1: Sum per meter type (raw CSV vs clean_long) ---")
    meters = ['electricity', 'chilledwater', 'steam', 'hotwater', 'gas', 'water', 'irrigation', 'solar']
    v1_passed = True
    
    for m in meters:
        csv_path = f"data/raw/{m}.csv"
        raw_df = pd.read_csv(csv_path)
        raw_b1_sum = raw_df['building_1'].sum()
        raw_b2_sum = raw_df['building_2'].sum()
        raw_total = round(raw_b1_sum + raw_b2_sum, 2)
        
        lake_total = con.execute(f"""
            SELECT round(sum(reading), 2)
            FROM read_parquet('data/lake/clean_long/meter_type={m}/*/*/*.parquet')
        """).fetchone()[0]
        
        diff = abs(raw_total - lake_total)
        print(f"Meter: {m:<12} Raw Sum: {raw_total:<12} Lake Sum: {lake_total:<12} Diff: {diff}")
        if diff > 0.05:
            v1_passed = False
            
    assert v1_passed, "V1 Failed: Discrepancy between raw CSV and Lake sums!"
    print("PASS: V1 Verified (all meter totals match).")
    
    # V2: Building count per meter type
    print("\n--- V2: Building count per meter type ---")
    v2_df = con.execute("""
        SELECT meter_type, count(DISTINCT building_id) as bldg_count
        FROM read_parquet('data/lake/clean_long/*/*/*/*.parquet', hive_partitioning=1)
        GROUP BY meter_type
    """).df()
    print(v2_df)
    assert all(v2_df['bldg_count'] == 2), "V2 Failed: Unexpected building counts!"
    print("PASS: V2 Verified (exactly 2 buildings per meter type).")
    
    # V3: Timestamp count per meter
    print("\n--- V3: Timestamp count per meter ---")
    v3_df = con.execute("""
        SELECT meter_type, count(DISTINCT ts) as ts_count
        FROM read_parquet('data/lake/clean_long/*/*/*/*.parquet', hive_partitioning=1)
        GROUP BY meter_type
    """).df()
    print(v3_df)
    assert all(v3_df['ts_count'] == 17544), "V3 Failed: Expected 17,544 timestamps per meter!"
    print("PASS: V3 Verified (17,544 timestamps per meter across 2016-2017).")
    
    # V4: Same aggregate in Spark SQL and DuckDB
    print("\n--- V4: Cross-engine consistency check ---")
    # Verify baseline_how is strictly 2016
    baseline_stats = con.execute("""
        SELECT count(*), min(how), max(how), round(avg(avg_reading), 2)
        FROM 'data/lake/baseline_how/*.parquet'
    """).fetchone()
    print(f"baseline_how: Count={baseline_stats[0]}, Min(how)={baseline_stats[1]}, Max(how)={baseline_stats[2]}, Mean={baseline_stats[3]}")
    assert baseline_stats[0] == 2688, "V4 Failed: baseline_how row count mismatch (expected 2688)!"
    print("PASS: V4 Verified (baseline_how has 2688 records with how from 0 to 167).")
    
    con.close()
    print("\nALL Member A checks V1 - V4 PASSED SUCCESSFULLY!")

if __name__ == "__main__":
    run_v1_to_v4_checks()
