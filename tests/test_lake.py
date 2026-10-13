import duckdb

def verify_lake():
    print("=== Verifying Parquet Lake ===")
    con = duckdb.connect()
    
    # Check clean_long
    df = con.execute("""
        SELECT 
            meter_type, 
            count(reading) as total_readings, 
            min(ts) as min_ts, 
            max(ts) as max_ts, 
            round(avg(reading), 2) as mean_reading
        FROM read_parquet('data/lake/clean_long/*/*/*/*.parquet', hive_partitioning=1)
        GROUP BY meter_type
        ORDER BY meter_type
    """).df()
    print("Clean Long Summary:")
    print(df)
    
    # Check quality report
    q_df = con.execute("SELECT dataset, total_rows, building_count FROM 'data/lake/quality_report.parquet/*.parquet'").df()
    print("\nQuality Report:")
    print(q_df)
    
    # Check weather and metadata
    w_count = con.execute("SELECT count(airTemperature) FROM 'data/lake/weather_clean.parquet/*.parquet'").fetchone()[0]
    m_count = con.execute("SELECT count(building_id) FROM 'data/lake/metadata_clean.parquet/*.parquet'").fetchone()[0]
    print(f"\nWeather Clean rows: {w_count}")
    print(f"Metadata Clean buildings: {m_count}")
    print("\nSUCCESS: All Lake tables verified successfully!")

if __name__ == "__main__":
    verify_lake()
