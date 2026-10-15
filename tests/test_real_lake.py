import os
import duckdb
import pandas as pd

def run_real_lake_verification():
    print("=== Running Real Lake Verification Checks V1 - V4 ===")
    con = duckdb.connect()
    
    # 1. Total row count in clean_long
    print("\n--- Checking Total Clean Rows in data/real_lake/clean_long ---")
    parquet_pattern = "data/real_lake/clean_long/*/*/*/*.parquet"
    total_lake_rows = con.execute(f"SELECT count(*) FROM read_parquet('{parquet_pattern}', hive_partitioning=1)").fetchone()[0]
    print(f"Total Clean Rows in Lake: {total_lake_rows}")
    assert total_lake_rows == 5694410, f"Expected exactly 5,694,410 rows, got {total_lake_rows}"
    print("PASS: Exactly 5,694,410 clean rows present in Parquet lake.")
    
    # 2. V1: Per-meter row count reconciliation
    print("\n--- V1: Meter Breakdown Reconciliation ---")
    expected_meter_counts = {
        "electricity": 2553072,
        "chilledwater": 1207550,
        "steam": 631852,
        "hotwater": 579955,
        "gas": 343836,
        "water": 189712,
        "irrigation": 136941,
        "solar": 51492
    }
    
    df_meters = con.execute(f"""
        SELECT meter_type, count(*) as row_count, count(DISTINCT building_id) as bldg_count
        FROM read_parquet('{parquet_pattern}', hive_partitioning=1)
        GROUP BY meter_type
        ORDER BY row_count DESC
    """).df()
    print(df_meters)
    
    for _, row in df_meters.iterrows():
        m = row["meter_type"]
        cnt = row["row_count"]
        exp = expected_meter_counts[m]
        assert cnt == exp, f"Mismatch for {m}: expected {exp}, got {cnt}"
    print("PASS: V1 Verified (all 8 meter streams match exact contract figures).")
    
    # 3. V2: Distinct building count and site coverage
    print("\n--- V2: Distinct Building Count & Site Coverage ---")
    distinct_buildings = con.execute(f"""
        SELECT count(DISTINCT building_id)
        FROM read_parquet('{parquet_pattern}', hive_partitioning=1)
    """).fetchone()[0]
    print(f"Distinct Buildings in Lake: {distinct_buildings}")
    assert distinct_buildings == 158, f"Expected 158 distinct buildings, got {distinct_buildings}"
    
    # Check metadata_clean
    meta_df = con.execute("SELECT * FROM read_parquet('data/real_lake/metadata_clean.parquet/*.parquet')").df()
    distinct_sites = meta_df["site_id"].nunique()
    print(f"Distinct Sites in metadata_clean: {distinct_sites}")
    assert distinct_sites == 17, f"Expected 17 distinct sites, got {distinct_sites}"
    assert len(meta_df) == 158, f"Expected 158 metadata records, got {len(meta_df)}"
    print("PASS: V2 Verified (158 distinct buildings across 17 sites).")
    
    # 4. V3: Physical validity (no negative readings, no null timestamps or IDs)
    print("\n--- V3: Physical Validity Checks ---")
    neg_count = con.execute(f"""
        SELECT count(*)
        FROM read_parquet('{parquet_pattern}', hive_partitioning=1)
        WHERE reading < 0 OR reading IS NULL OR ts IS NULL OR building_id IS NULL
    """).fetchone()[0]
    assert neg_count == 0, f"Found {neg_count} invalid/negative/null rows in clean_long!"
    print("PASS: V3 Verified (zero negative readings, zero null timestamps or IDs).")
    
    # 5. V4: Weather Magnus calculation integrity
    print("\n--- V4: Weather Clean Relative Humidity Checks ---")
    weather_stats = con.execute("""
        SELECT count(*), min(rel_humidity), max(rel_humidity), round(avg(rel_humidity), 2)
        FROM read_parquet('data/real_lake/weather_clean.parquet/*.parquet')
    """).fetchone()
    print(f"Weather: Count={weather_stats[0]}, Min(RH)={weather_stats[1]:.2f}%, Max(RH)={weather_stats[2]:.2f}%, Avg(RH)={weather_stats[3]:.2f}%")
    assert weather_stats[1] >= 0.0 and weather_stats[2] <= 100.0, "Relative humidity out of bounds [0, 100]!"
    print("PASS: V4 Verified (weather cleaned with valid relative humidity bounds).")
    
    # 6. V5: Baseline Hour-of-Week Verification
    print("\n--- V5: Baseline Hour-of-Week (baseline_how) Checks ---")
    with open("config/ml_subset_150_ids.txt") as f:
        ml_150_ids = set(line.strip() for line in f if line.strip())
    with open("config/lake_extras_irrigation_ids.txt") as f:
        extra_ids = set(line.strip() for line in f if line.strip())
        
    df_how = con.execute("SELECT * FROM read_parquet('data/real_lake/baseline_how/*.parquet')").df()
    bldgs_in_how = set(df_how["building_id"].unique())
    
    print(f"Distinct buildings in baseline_how: {len(bldgs_in_how)}")
    assert len(bldgs_in_how) == 150, f"Expected exactly 150 buildings in baseline_how, got {len(bldgs_in_how)}"
    assert bldgs_in_how == ml_150_ids, "baseline_how building set does not match 150 ML subset exactly!"
    
    # Verify none of the 8 extras are present
    extras_overlap = bldgs_in_how.intersection(extra_ids)
    assert len(extras_overlap) == 0, f"Found extras in baseline_how: {extras_overlap}"
    print("PASS: Exactly 150 forecasting buildings in baseline_how (0 extras).")
    
    # Check 168 how slots per series
    series_how_counts = con.execute("""
        SELECT building_id, meter_type, count(distinct how) as how_count, count(*) as row_count
        FROM read_parquet('data/real_lake/baseline_how/*.parquet')
        GROUP BY building_id, meter_type
    """).df()
    assert (series_how_counts["how_count"] == 168).all(), "Some series do not have exactly 168 HOW slots!"
    assert (series_how_counts["row_count"] == 168).all(), "Duplicate HOW slots found in series!"
    total_series = len(series_how_counts)
    total_how_rows = len(df_how)
    print(f"Total series in baseline_how: {total_series}, Total rows: {total_how_rows} ({total_series} * 168 = {total_series * 168})")
    assert total_series == 321, f"Expected 321 series in 2016 baseline, got {total_series}"
    assert total_how_rows == 53928, f"Expected 53,928 rows, got {total_how_rows}"
    print("PASS: Exactly 168 HOW slots (0 to 167) for all 321 series.")
    
    # Sample recomputation from 2016 clean_long to prove it is built from 2016 only
    sample_building = "Fox_office_Tristan"
    sample_meter = "electricity"
    sample_actual = con.execute("""
        SELECT how, avg_reading, std_reading
        FROM read_parquet('data/real_lake/baseline_how/*.parquet')
        WHERE building_id = ? AND meter_type = ?
        ORDER BY how LIMIT 5
    """, [sample_building, sample_meter]).fetchall()
    
    sample_expected = con.execute(f"""
        SELECT 
            CAST(DAYOFWEEK(ts) * 24 + HOUR(ts) AS INTEGER) AS how,
            ROUND(AVG(reading), 4) AS avg_reading,
            ROUND(COALESCE(STDDEV_SAMP(reading), 0.0), 4) AS std_reading
        FROM read_parquet('{parquet_pattern}', hive_partitioning=1)
        WHERE building_id = ? AND meter_type = ? AND year = 2016
        GROUP BY how
        ORDER BY how LIMIT 5
    """, [sample_building, sample_meter]).fetchall()
    
    assert sample_actual == sample_expected, f"Mismatch in sample recomputation for {sample_building}!"
    print(f"PASS: Sample recomputation for {sample_building} ({sample_meter}) strictly matches 2016 clean_long.")

    # 7. V6: Alerts History Row Counts and Per-Meter Breakdown
    print("\n--- V6: Alerts History Reconciliation Checks ---")
    total_alerts = con.execute("""
        SELECT count(*) 
        FROM read_parquet('data/real_lake/alerts_history/*/*/*.parquet', hive_partitioning=1)
        WHERE year = 2017
    """).fetchone()[0]
    print(f"Total 2017 Alerts in Lake: {total_alerts}")
    assert total_alerts == 25655, f"Expected 25,655 alerts, got {total_alerts}"

    per_meter_alerts = dict(con.execute("""
        SELECT meter_type, count(*) 
        FROM read_parquet('data/real_lake/alerts_history/*/*/*.parquet', hive_partitioning=1)
        WHERE year = 2017
        GROUP BY meter_type
    """).fetchall())
    expected_meter_alerts = {
        "electricity": 11879,
        "gas": 4262,
        "chilledwater": 4205,
        "solar": 3038,
        "water": 1957,
        "hotwater": 244,
        "steam": 70
    }
    assert per_meter_alerts == expected_meter_alerts, f"Mismatch in V6 meter alert counts: {per_meter_alerts}"
    print("PASS: V6 Verified (exactly 25,655 alerts across all 7 active meter types in 2017).")
    
    con.close()
    print("\nALL Real Lake Verification Checks V1 - V6 PASSED SUCCESSFULLY!")

if __name__ == "__main__":
    run_real_lake_verification()

