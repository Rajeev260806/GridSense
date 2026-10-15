import os
import argparse
import duckdb

WAREHOUSE_DB_PATH = "data/warehouse.duckdb"

def init_warehouse(db_path: str = WAREHOUSE_DB_PATH, use_real: bool = False):
    """
    Task E10: Creates DuckDB Analytical Warehouse views and dimensions
    over the Parquet Data Lake.
    """
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    con = duckdb.connect(db_path)
    
    lake_dir = "data/real_lake" if use_real else "data/lake"
    print(f"Initializing DuckDB Warehouse at '{db_path}' using lake '{lake_dir}'...")
    
    # 1. Base lake views
    con.execute(f"""
        CREATE OR REPLACE VIEW v_clean_long AS
        SELECT * FROM read_parquet('{lake_dir}/clean_long/*/*/*/*.parquet', hive_partitioning=1);
    """)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW v_agg_building_daily AS
        SELECT * FROM read_parquet('{lake_dir}/agg_building_daily/*/*/*.parquet', hive_partitioning=1);
    """)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW v_agg_site_hourly AS
        SELECT * FROM read_parquet('{lake_dir}/agg_site_hourly/*/*/*.parquet', hive_partitioning=1);
    """)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW v_baseline_how AS
        SELECT * FROM read_parquet('{lake_dir}/baseline_how/*.parquet');
    """)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW v_weather_clean AS
        SELECT * FROM read_parquet('{lake_dir}/weather_clean.parquet/*.parquet');
    """)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW v_metadata_clean AS
        SELECT * FROM read_parquet('{lake_dir}/metadata_clean.parquet/*.parquet');
    """)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW v_quality_report AS
        SELECT * FROM read_parquet('{lake_dir}/quality_report.parquet/*.parquet');
    """)
    
    # 2. Dimensions
    con.execute("""
        CREATE OR REPLACE TABLE dim_building AS
        SELECT DISTINCT
            building_id,
            site_id,
            primaryspaceusage,
            sqm
        FROM v_metadata_clean;
    """)
    
    con.execute("""
        CREATE OR REPLACE TABLE dim_site AS
        SELECT 
            site_id,
            count(DISTINCT building_id) as total_buildings,
            coalesce(sum(sqm), 0.0) as total_site_sqm
        FROM dim_building
        GROUP BY site_id;
    """)
    
    # Summary
    views = con.execute("SHOW TABLES;").fetchall()
    print("Warehouse initialized with the following tables/views:")
    for v in views:
        count = con.execute(f"SELECT count(*) FROM {v[0]};").fetchone()[0]
        print(f"  - {v[0]}: {count} records")
        
    con.close()
    print("SUCCESS: DuckDB Analytical Warehouse Layer initialized.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GridSense DuckDB Analytical Warehouse")
    parser.add_argument("--real", action="store_true", help="Point warehouse views to real lake data in data/real_lake")
    parser.add_argument("--db-path", default=WAREHOUSE_DB_PATH, help="Path to DuckDB database file")
    args = parser.parse_args()
    init_warehouse(db_path=args.db_path, use_real=args.real)
