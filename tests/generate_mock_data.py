import os
import time
import pandas as pd
import numpy as np

def generate_mock_bdg2_data():
    """Generates mock BDG2 data for smoke tests so we don't have to download the ~365 MB real dataset."""
    print("Generating mock BDG2 dataset in data/raw...")
    os.makedirs("data/raw", exist_ok=True)
    
    # 8 raw meter files
    meters = ['electricity.csv', 'chilledwater.csv', 'steam.csv', 'hotwater.csv', 'gas.csv', 'water.csv', 'irrigation.csv', 'solar.csv']
    for m in meters:
        if not os.path.exists(f"data/raw/{m}"):
            # Create a mock with 17,544 rows (2 years of hourly data)
            df = pd.DataFrame({
                'timestamp': pd.date_range('2016-01-01', periods=17544, freq='h'),
                'building_1': np.random.rand(17544) * 100,
                'building_2': np.random.rand(17544) * 50
            })
            df.to_csv(f"data/raw/{m}", index=False)
            
    # weather and metadata
    if not os.path.exists("data/raw/weather.csv"):
        pd.DataFrame({'site_id': ['site_1']*100, 'timestamp': pd.date_range('2016-01-01', periods=100, freq='h'), 'airTemperature': [20.0]*100}).to_csv("data/raw/weather.csv", index=False)
    if not os.path.exists("data/raw/metadata.csv"):
        pd.DataFrame({'building_id': ['building_1', 'building_2'], 'site_id': ['site_1', 'site_1'], 'primaryspaceusage': ['Office', 'Education']}).to_csv("data/raw/metadata.csv", index=False)
    
    print("Mock BDG2 data generated successfully.")

if __name__ == "__main__":
    generate_mock_bdg2_data()
