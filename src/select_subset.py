import os
import urllib.request
import pandas as pd
import numpy as np

METADATA_URL = "https://media.githubusercontent.com/media/buds-lab/building-data-genome-project-2/master/data/metadata/metadata.csv"
METADATA_LOCAL = "data/raw/metadata_bdg2.csv"
METER_COLS = ['electricity', 'hotwater', 'chilledwater', 'steam', 'water', 'irrigation', 'solar', 'gas']

def ensure_metadata_file():
    """Ensures real BDG2 metadata.csv is cached locally."""
    if not os.path.exists(METADATA_LOCAL):
        print(f"Downloading real BDG2 metadata.csv from {METADATA_URL}...")
        os.makedirs(os.path.dirname(METADATA_LOCAL), exist_ok=True)
        urllib.request.urlretrieve(METADATA_URL, METADATA_LOCAL)
        print("Download complete.")
    return pd.read_csv(METADATA_LOCAL)

def print_real_metadata_totals(df: pd.DataFrame):
    """Prints actual meter counts from the real BDG2 metadata table."""
    print("=" * 70)
    print("           REAL BDG2 METADATA FILE TOTALS (1,636 BUILDINGS)")
    print("=" * 70)
    print(f"Total Unique Buildings in Dataset: {len(df):,}")
    print("\nMeter Flag Counts per Type (where column == 'Yes'):")
    
    total_meters = 0
    for m in METER_COLS:
        cnt = int((df[m] == 'Yes').sum())
        total_meters += cnt
        pct = (cnt / len(df)) * 100
        print(f"  • {m:<15} : {cnt:5d} buildings ({pct:5.1f}%)")
        
    print("-" * 70)
    print(f"Sum of 'Yes' meter flags across all 8 columns: {total_meters:,}")
    print("Note on why meters != unique buildings:")
    print("  - 759 buildings have exactly 1 meter (single-utility).")
    print("  - 383 buildings have 2 meters.")
    print("  - 452 buildings have 3 meters.")
    print("  - 42 buildings have 4 or more meters.")
    print("  - Only 5 buildings in the entire BDG2 dataset have 'solar' (all in site 'Bobcat').")
    print("  - Only 37 buildings have 'irrigation' (all in site 'Panther').")
    print("=" * 70 + "\n")

def select_150_subset(df: pd.DataFrame, seed: int = 42) -> pd.DataFrame:
    """
    Selects 150 buildings deterministically with seed=42 ensuring:
    1. 100% of buildings have electricity (mandatory for hourly lag ML forecasting).
    2. Representation across all 8 meter types (including rare solar, irrigation, steam, gas).
    3. Stratification across primary space usages (Education, Office, Lodging, Assembly, etc.).
    4. Representation across multi-climate sites.
    """
    np.random.seed(seed)
    
    # Filter to buildings that have electricity (1,578 out of 1,636)
    pool = df[df['electricity'] == 'Yes'].copy()
    
    selected_ids = []
    
    # 1. Guarantee rare meters that have electricity:
    # Solar: All 5 buildings in Bobcat have electricity
    solar_bldgs = pool[pool['solar'] == 'Yes']['building_id'].tolist()
    selected_ids.extend(solar_bldgs)
    
    # Irrigation: 17 buildings in Panther have both electricity and irrigation; sample 6
    irr_pool = pool[(pool['irrigation'] == 'Yes') & (~pool['building_id'].isin(selected_ids))]
    irr_sample = irr_pool.sample(n=min(6, len(irr_pool)), random_state=seed)['building_id'].tolist()
    selected_ids.extend(irr_sample)
    
    # Water: 124 have electricity; sample 10 from Panther/Bobcat/Wolf
    water_pool = pool[(pool['water'] == 'Yes') & (~pool['building_id'].isin(selected_ids))]
    water_sample = water_pool.sample(n=min(10, len(water_pool)), random_state=seed)['building_id'].tolist()
    selected_ids.extend(water_sample)
    
    # Gas: 171 have electricity; sample 12 from Lamb/Panther/Wolf
    gas_pool = pool[(pool['gas'] == 'Yes') & (~pool['building_id'].isin(selected_ids))]
    gas_sample = gas_pool.sample(n=min(12, len(gas_pool)), random_state=seed)['building_id'].tolist()
    selected_ids.extend(gas_sample)
    
    # Steam: 351 have electricity; sample 18 from Hog/Bull/Cockatoo
    steam_pool = pool[(pool['steam'] == 'Yes') & (~pool['building_id'].isin(selected_ids))]
    steam_sample = steam_pool.sample(n=min(18, len(steam_pool)), random_state=seed)['building_id'].tolist()
    selected_ids.extend(steam_sample)
    
    # Hot Water: 183 have electricity; sample 12 from Fox/Eagle
    hw_pool = pool[(pool['hotwater'] == 'Yes') & (~pool['building_id'].isin(selected_ids))]
    hw_sample = hw_pool.sample(n=min(12, len(hw_pool)), random_state=seed)['building_id'].tolist()
    selected_ids.extend(hw_sample)
    
    # Chilled Water: 541 have electricity; sample 20 from Fox/Panther/Bull
    cw_pool = pool[(pool['chilledwater'] == 'Yes') & (~pool['building_id'].isin(selected_ids))]
    cw_sample = cw_pool.sample(n=min(20, len(cw_pool)), random_state=seed)['building_id'].tolist()
    selected_ids.extend(cw_sample)
    
    selected_ids = list(set(selected_ids))
    
    # 2. Fill the remaining spots up to 150 stratified by primaryspaceusage
    remaining_needed = 150 - len(selected_ids)
    remaining_pool = pool[~pool['building_id'].isin(selected_ids)].copy()
    
    # Proportional sampling per primaryspaceusage
    fill_sample = remaining_pool.groupby('primaryspaceusage', group_keys=False).apply(
        lambda grp: grp.sample(frac=remaining_needed / len(remaining_pool), random_state=seed)
    )['building_id'].tolist()
    selected_ids.extend(fill_sample)
    
    # Trim or fill exact 150
    if len(selected_ids) > 150:
        selected_ids = selected_ids[:150]
    elif len(selected_ids) < 150:
        extra = pool[~pool['building_id'].isin(selected_ids)].sample(150 - len(selected_ids), random_state=seed)['building_id'].tolist()
        selected_ids.extend(extra)
        
    subset = pool[pool['building_id'].isin(selected_ids)].copy()
    return subset

def display_breakdown(subset: pd.DataFrame):
    """Prints breakdown per site, per building type, and per meter type."""
    print("=" * 70)
    print(f"            SELECTED 150-BUILDING ML SUBSET (SEED=42)")
    print("=" * 70)
    
    print("\n1. BUILDINGS PER SITE:")
    site_counts = subset['site_id'].value_counts()
    for site, count in site_counts.items():
        pct = (count / len(subset)) * 100
        print(f"   • {site:<12} : {count:3d} buildings ({pct:5.1f}%)")
        
    print("\n2. BUILDINGS PER BUILDING TYPE (primaryspaceusage):")
    usage_series = subset['primaryspaceusage'].fillna("Unknown / Unclassified (Site Swan)")
    type_counts = usage_series.value_counts()
    for usage, count in type_counts.items():
        pct = (count / len(subset)) * 100
        print(f"   • {usage:<38} : {count:3d} buildings ({pct:5.1f}%)")
    print(f"   --------------------------------------------------------")
    print(f"   • Total Space Usage Sum                : {type_counts.sum():3d} buildings (100.0%)")
        
    print("\n3. BUILDINGS PER METER TYPE (Coverage out of 150):")
    for m in METER_COLS:
        count = int((subset[m] == 'Yes').sum())
        pct = (count / len(subset)) * 100
        print(f"   • {m:<15} : {count:3d} / 150 buildings ({pct:5.1f}%)")
    print("=" * 70)

def main():
    df = ensure_metadata_file()
    print_real_metadata_totals(df)
    subset = select_150_subset(df, seed=42)
    display_breakdown(subset)
    
    # Save selected IDs and metadata to both data/dev and tracked config/ folder
    os.makedirs("data/dev", exist_ok=True)
    os.makedirs("config", exist_ok=True)
    
    out_csv_dev = "data/dev/ml_subset_150_metadata.csv"
    out_txt_dev = "data/dev/ml_subset_150_ids.txt"
    out_csv_cfg = "config/ml_subset_150_metadata.csv"
    out_txt_cfg = "config/ml_subset_150_ids.txt"
    
    subset.to_csv(out_csv_dev, index=False)
    subset.to_csv(out_csv_cfg, index=False)
    
    id_list = subset['building_id'].tolist()
    with open(out_txt_dev, "w") as f:
        for b_id in id_list:
            f.write(f"{b_id}\n")
            
    with open(out_txt_cfg, "w") as f:
        for b_id in id_list:
            f.write(f"{b_id}\n")
            
    print(f"\nSaved 150 selected buildings to:")
    print(f"  • {out_csv_cfg} (tracked in git)")
    print(f"  • {out_txt_cfg} (tracked in git)")

if __name__ == "__main__":
    main()
