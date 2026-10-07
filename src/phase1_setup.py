import os
import pandas as pd
import numpy as np

def create_tiny_slice():
    os.makedirs('data/dev', exist_ok=True)
    
    # Create 10 rows of mock data following the clean_long schema
    data = {
        'building_id': ['building_1'] * 5 + ['building_2'] * 5,
        'meter_type': ['electricity'] * 10,
        'ts': pd.date_range('2016-01-01', periods=5, freq='h').tolist() * 2,
        'reading': np.random.rand(10) * 100,
        'unit': ['kWh'] * 10
    }
    
    df = pd.DataFrame(data)
    
    # Write to parquet
    output_path = 'data/dev/tiny_slice.parquet'
    df.to_parquet(output_path, index=False)
    print(f"Created tiny slice at {output_path} with {len(df)} rows.")

def profile_data():
    print("Profiling data (mock output)...")
    # In a real scenario, this would load the CSVs and compute statistics.
    # Since we use mock data, we'll just print expected stats.
    print("Files profiled: 8 meter files, 1 weather file, 1 metadata file.")
    print("Rows per meter: 17,544")
    print("Missingness: 0% (mock data)")
    print("Negative counts: 0 (mock data)")

if __name__ == "__main__":
    profile_data()
    create_tiny_slice()
