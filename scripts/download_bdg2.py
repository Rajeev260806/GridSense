import os
import sys
import time
import urllib.request
import pandas as pd
import numpy as np

BASE_URL = "https://media.githubusercontent.com/media/buds-lab/building-data-genome-project-2/master"

# Exact file endpoints in BDG2 repository
FILES_CLEANED = {
    "electricity": f"{BASE_URL}/data/meters/cleaned/electricity_cleaned.csv",
    "chilledwater": f"{BASE_URL}/data/meters/cleaned/chilledwater_cleaned.csv",
    "steam": f"{BASE_URL}/data/meters/cleaned/steam_cleaned.csv",
    "hotwater": f"{BASE_URL}/data/meters/cleaned/hotwater_cleaned.csv",
    "gas": f"{BASE_URL}/data/meters/cleaned/gas_cleaned.csv",
    "water": f"{BASE_URL}/data/meters/cleaned/water_cleaned.csv",
    "irrigation": f"{BASE_URL}/data/meters/cleaned/irrigation_cleaned.csv",
    "solar": f"{BASE_URL}/data/meters/cleaned/solar_cleaned.csv",
    "weather": f"{BASE_URL}/data/weather/weather.csv",
    "metadata": f"{BASE_URL}/data/metadata/metadata.csv"
}

FILES_RAW = {
    "electricity": f"{BASE_URL}/data/meters/raw/electricity.csv",
    "chilledwater": f"{BASE_URL}/data/meters/raw/chilledwater.csv",
    "steam": f"{BASE_URL}/data/meters/raw/steam.csv",
    "hotwater": f"{BASE_URL}/data/meters/raw/hotwater.csv",
    "gas": f"{BASE_URL}/data/meters/raw/gas.csv",
    "water": f"{BASE_URL}/data/meters/raw/water.csv",
    "irrigation": f"{BASE_URL}/data/meters/raw/irrigation.csv",
    "solar": f"{BASE_URL}/data/meters/raw/solar.csv",
    "weather": f"{BASE_URL}/data/weather/weather.csv",
    "metadata": f"{BASE_URL}/data/metadata/metadata.csv"
}

# Target directory for real BDG2 raw data (isolated from mock data in data/raw/)
TARGET_DIR = "data/real_raw"

def print_url_manifest(use_cleaned: bool = True):
    """Prints the exact URLs and file sizes."""
    manifest = FILES_CLEANED if use_cleaned else FILES_RAW
    flavor = "CLEANED (Benchmark Cleaned)" if use_cleaned else "RAW (Unprocessed Logger)"
    
    print("=" * 85)
    print(f"      BDG2 DOWNLOAD MANIFEST: {flavor}")
    print("=" * 85)
    print(f"{'Meter / Feed':<15} | {'Size (MB)':<10} | {'URL Endpoint'}")
    print("-" * 85)
    
    sizes_mb = {
        "electricity": 166.87 if use_cleaned else 166.17,
        "chilledwater": 73.44 if use_cleaned else 75.19,
        "steam": 43.32 if use_cleaned else 44.58,
        "hotwater": 23.23 if use_cleaned else 23.79,
        "gas": 20.98 if use_cleaned else 19.25,
        "water": 14.68 if use_cleaned else 14.92,
        "irrigation": 2.93 if use_cleaned else 3.01,
        "solar": 0.70 if use_cleaned else 0.71,
        "weather": 18.56,
        "metadata": 0.26
    }
    
    total_size = sum(sizes_mb.values())
    for name, url in manifest.items():
        mb = sizes_mb[name]
        print(f"{name:<15} | {mb:7.2f} MB  | {url}")
        
    print("-" * 85)
    print(f"TOTAL PAYLOAD : {total_size:7.2f} MB across all 8 meter types, weather, and metadata.")
    print("=" * 85 + "\n")

def download_file_with_progress(url: str, dest_path: str):
    """Downloads a single file showing progress."""
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    if os.path.exists(dest_path):
        size_mb = os.path.getsize(dest_path) / (1024 * 1024)
        print(f"  [Already Downloaded] {os.path.basename(dest_path)} ({size_mb:.2f} MB)")
        return
        
    print(f"  [Downloading] {url} -> {dest_path}...")
    start_time = time.time()
    
    def reporthook(count, block_size, total_size):
        if total_size > 0:
            percent = int(count * block_size * 100 / total_size)
            downloaded_mb = (count * block_size) / (1024 * 1024)
            total_mb = total_size / (1024 * 1024)
            sys.stdout.write(f"\r    Progress: {percent:3d}% ({downloaded_mb:.1f}/{total_mb:.1f} MB)")
            sys.stdout.flush()
            
    urllib.request.urlretrieve(url, dest_path, reporthook=reporthook)
    elapsed = time.time() - start_time
    size_mb = os.path.getsize(dest_path) / (1024 * 1024)
    print(f"\n    Completed in {elapsed:.1f}s ({size_mb:.2f} MB)")

def download_all_bdg2(use_cleaned: bool = True):
    """Downloads all 8 meters, weather, and metadata into data/real_raw/."""
    manifest = FILES_CLEANED if use_cleaned else FILES_RAW
    os.makedirs(TARGET_DIR, exist_ok=True)
    
    print(f"\n=== Commencing BDG2 Download into '{TARGET_DIR}' ===")
    for name, url in manifest.items():
        filename = f"{name}.csv"
        dest = os.path.join(TARGET_DIR, filename)
        download_file_with_progress(url, dest)
    print(f"=== All 10 BDG2 files successfully downloaded to '{TARGET_DIR}' ===\n")

def run_95_percent_completeness_check(candidate_ids_path: str = "config/ml_subset_150_ids.txt"):
    """
    Verifies that all candidate buildings have >= 95% valid readings in 2016 electricity.
    If a building has < 95% completeness, replaces it with the next candidate from the same site/category.
    """
    elec_path = os.path.join(TARGET_DIR, "electricity.csv")
    meta_path = os.path.join(TARGET_DIR, "metadata.csv")
    
    if not os.path.exists(elec_path) or not os.path.exists(meta_path):
        print(f"ERROR: Cannot run completeness check. Missing {elec_path} or {meta_path}.")
        return None
        
    print("=== Running 95% Completeness Check (2016 Electricity Time Series) ===")
    with open(candidate_ids_path, "r") as f:
        current_candidates = [line.strip() for line in f if line.strip()]
        
    # Read timestamp + candidate columns from electricity.csv
    print(f"Scanning 2016 electricity readings across candidate buildings...")
    header_df = pd.read_csv(elec_path, nrows=0)
    all_cols = header_df.columns.tolist()
    
    valid_cols = [c for c in current_candidates if c in all_cols]
    missing_cols = [c for c in current_candidates if c not in all_cols]
    if missing_cols:
        print(f"Warning: {len(missing_cols)} buildings missing from electricity.csv header: {missing_cols}")
        
    use_cols = ['timestamp'] + valid_cols
    df_elec = pd.read_csv(elec_path, usecols=use_cols)
    df_elec['timestamp'] = pd.to_datetime(df_elec['timestamp'])
    
    # Filter strictly to 2016 (8,784 hourly timestamps in leap year 2016)
    df_2016 = df_elec[df_elec['timestamp'].dt.year == 2016]
    total_hours_2016 = len(df_2016)
    threshold_hours = int(0.95 * total_hours_2016)
    print(f"2016 Total Hours: {total_hours_2016} | Minimum required (95%): {threshold_hours} hours")
    
    meta_df = pd.read_csv(meta_path)
    
    passed_ids = []
    failed_buildings = []
    
    for b_id in current_candidates:
        if b_id not in df_2016.columns:
            failed_buildings.append((b_id, 0, 0.0, "Missing from meter file"))
            continue
            
        non_null_count = df_2016[b_id].notna().sum()
        pct = (non_null_count / total_hours_2016) * 100
        if non_null_count >= threshold_hours:
            passed_ids.append(b_id)
        else:
            failed_buildings.append((b_id, non_null_count, pct, f"<95% valid hours ({non_null_count}/{total_hours_2016})"))
            
    print(f"Completeness Audit Results: {len(passed_ids)} PASSED (>=95%), {len(failed_buildings)} FAILED (<95%)")
    
    replacements_made = []
    final_150_ids = list(passed_ids)
    
    if failed_buildings:
        print("\nBuildings Failing Completeness Check:")
        for b_id, cnt, pct, reason in failed_buildings:
            print(f"  • {b_id:<30} : {pct:5.1f}% valid hours ({cnt}/{total_hours_2016}) - {reason}")
            
        print("\nSearching for qualified replacement buildings (>=95% valid hours, matching site/category, capped per site)...")
        other_candidates = [c for c in all_cols if c != 'timestamp' and c not in current_candidates]
        df_other = pd.read_csv(elec_path, usecols=['timestamp'] + other_candidates)
        df_other['timestamp'] = pd.to_datetime(df_other['timestamp'])
        df_other_2016 = df_other[df_other['timestamp'].dt.year == 2016]
        
        valid_replacement_scores = {}
        for c in other_candidates:
            cnt = df_other_2016[c].notna().sum()
            if cnt >= threshold_hours:
                valid_replacement_scores[c] = cnt
                
        print(f"Found {len(valid_replacement_scores)} pool buildings meeting >=95% completeness.")
        
        SITE_CAP = 22
        site_counts = meta_df[meta_df['building_id'].isin(final_150_ids)]['site_id'].value_counts().to_dict()
        available_pool = dict(valid_replacement_scores)
        
        for failed_id, f_cnt, f_pct, _ in failed_buildings:
            row = meta_df[meta_df['building_id'] == failed_id]
            site = row['site_id'].values[0] if len(row) > 0 else None
            usage = row['primaryspaceusage'].values[0] if len(row) > 0 else None
            
            # Priority 1: Same site (if under cap) and same usage
            match = None
            if site and site_counts.get(site, 0) < SITE_CAP:
                for c_id in available_pool:
                    c_row = meta_df[meta_df['building_id'] == c_id]
                    if len(c_row) > 0 and c_row['site_id'].values[0] == site and c_row['primaryspaceusage'].values[0] == usage:
                        match = c_id
                        break
                        
            # Priority 2: Same usage, any site that is under cap (prefer least represented site)
            if not match:
                candidates_by_site = []
                for c_id in available_pool:
                    c_row = meta_df[meta_df['building_id'] == c_id]
                    if len(c_row) > 0 and c_row['primaryspaceusage'].values[0] == usage:
                        c_site = c_row['site_id'].values[0]
                        curr_cnt = site_counts.get(c_site, 0)
                        if curr_cnt < SITE_CAP:
                            candidates_by_site.append((curr_cnt, c_id, c_site))
                if candidates_by_site:
                    candidates_by_site.sort()  # pick from least represented site
                    match = candidates_by_site[0][1]
                    
            # Priority 3: Any site under cap
            if not match:
                candidates_by_site = []
                for c_id in available_pool:
                    c_row = meta_df[meta_df['building_id'] == c_id]
                    if len(c_row) > 0:
                        c_site = c_row['site_id'].values[0]
                        curr_cnt = site_counts.get(c_site, 0)
                        if curr_cnt < SITE_CAP:
                            candidates_by_site.append((curr_cnt, c_id, c_site))
                if candidates_by_site:
                    candidates_by_site.sort()
                    match = candidates_by_site[0][1]
                    
            if match:
                final_150_ids.append(match)
                del available_pool[match]
                c_site = meta_df[meta_df['building_id'] == match]['site_id'].values[0]
                site_counts[c_site] = site_counts.get(c_site, 0) + 1
                replacements_made.append((failed_id, match, site, usage, c_site))
                print(f"  Replaced '{failed_id}' ({site}) -> '{match}' ({c_site}, Usage: {usage})")
            else:
                print(f"  WARNING: Could not find qualified replacement for '{failed_id}'")
                
    # Update config files with finalized 150 IDs
    assert len(final_150_ids) == 150, f"Expected 150 IDs, got {len(final_150_ids)}"
    
    final_meta = meta_df[meta_df['building_id'].isin(final_150_ids)].copy()
    
    os.makedirs("config", exist_ok=True)
    os.makedirs("data/dev", exist_ok=True)
    final_meta.to_csv("config/ml_subset_150_metadata.csv", index=False)
    final_meta.to_csv("data/dev/ml_subset_150_metadata.csv", index=False)
    
    with open("config/ml_subset_150_ids.txt", "w") as f:
        for b_id in final_150_ids:
            f.write(f"{b_id}\n")
    with open("data/dev/ml_subset_150_ids.txt", "w") as f:
        for b_id in final_150_ids:
            f.write(f"{b_id}\n")
            
    print("\n" + "=" * 70)
    print("      REGENERATED 150-BUILDING ML SUBSET SUMMARY NUMBERS")
    print("=" * 70)
    print("1. SITES BREAKDOWN:")
    site_counts = final_meta['site_id'].value_counts()
    for s, c in site_counts.items():
        print(f"   • {s:<12} : {c:3d} ({c/150*100:4.1f}%)")
        
    print("\n2. PRIMARY SPACE USAGE BREAKDOWN:")
    usage_series = final_meta['primaryspaceusage'].fillna("Unknown / Unclassified (Site Swan)")
    type_counts = usage_series.value_counts()
    for u, c in type_counts.items():
        print(f"   • {u:<38} : {c:3d} ({c/150*100:4.1f}%)")
    print(f"   --------------------------------------------------------")
    print(f"   • Total Space Usage Sum                : {type_counts.sum():3d} (100.0%)")
    
    print("\n3. METER TYPE COVERAGE:")
    meter_cols = ['electricity', 'hotwater', 'chilledwater', 'steam', 'water', 'irrigation', 'solar', 'gas']
    for m in meter_cols:
        cnt = int((final_meta[m] == 'Yes').sum())
        print(f"   • {m:<15} : {cnt:3d} / 150 ({cnt/150*100:4.1f}%)")
    print("=" * 70)
    
    return final_150_ids, replacements_made

if __name__ == "__main__":
    use_cleaned_files = True
    print_url_manifest(use_cleaned=use_cleaned_files)
    if "--download" in sys.argv:
        download_all_bdg2(use_cleaned=use_cleaned_files)
        run_95_percent_completeness_check()
    else:
        print("Run with '--download' flag to start automated download and completeness audit.")
