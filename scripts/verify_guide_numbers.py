import duckdb
import pandas as pd
import os

print("=== 1. CHECKING FORECAST SCORES ===")
scores = pd.read_csv("results/forecast_scores.csv")
p_r2 = scores[(scores["model_or_baseline"].str.contains("Persistence")) & (scores["evaluation_split"] == "Test 2017 All")]["r2"].iloc[0]
print(f"Persistence R2: {p_r2} (Guide says 0.9910)")
assert abs(p_r2 - 0.991) < 1e-4

rf_rmse = scores[(scores["model_or_baseline"].str.contains("Random Forest.*Day-Ahead")) & (scores["evaluation_split"] == "Test 2017 All")]["rmse"].iloc[0]
print(f"Day-Ahead RF RMSE: {rf_rmse} (Guide says 54.77)")
assert abs(rf_rmse - 54.773) < 1e-2

y_mae = scores[(scores["model_or_baseline"].str.contains("Yesterday")) & (scores["evaluation_split"] == "Test 2017 All")]["mae"].iloc[0]
print(f"Yesterday MAE: {y_mae} (Guide says 17.07)")
assert abs(y_mae - 17.0747) < 1e-2

print("\n=== 2. CHECKING REPLAY BENCHMARKS ===")
bench = pd.read_csv("results/replay_benchmarks.csv")
yr = bench[bench["run_name"].str.contains("Full-Year")].iloc[0]
assert yr["total_produced"] == 1218383
assert yr["dead_letter_count"] == 400
assert yr["duplicates_dropped"] == 200
assert yr["cold_storage_valid"] == 1217783
assert yr["hbase_meter_daily_rows"] == 51066
assert yr["hbase_alerts_count"] == 11880
assert yr["streaming_throughput_eps"] == 4230.5
print("Full-year replay benchmarks strictly verified!")

mo = bench[bench["run_name"].str.contains("1-Month")].iloc[0]
assert mo["total_produced"] == 101405
assert mo["dead_letter_count"] == 80
assert mo["duplicates_dropped"] == 40
assert mo["cold_storage_valid"] == 101285
assert mo["hbase_meter_daily_rows"] == 4251
assert mo["hbase_alerts_count"] == 808
assert mo["streaming_throughput_eps"] == 1718.7
print("1-Month replay benchmarks strictly verified!")

print("\n=== 3. CHECKING CONFIG COUNTS ===")
with open("config/ml_subset_150_ids.txt") as f:
    ml_ids = [l.strip() for l in f if l.strip()]
print(f"ML 150 IDs count: {len(ml_ids)}")
assert len(ml_ids) == 150

with open("config/lake_extras_irrigation_ids.txt") as f:
    irr_ids = [l.strip() for l in f if l.strip()]
print(f"Irrigation extras count: {len(irr_ids)}")
assert len(irr_ids) == 8

print("\n=== 4. CHECKING DUCKDB REAL LAKE COUNTS ===")
con = duckdb.connect()
clean_count = con.execute("SELECT count(*) FROM read_parquet('data/real_lake/clean_long/*/*/*/*.parquet', hive_partitioning=1)").fetchone()[0]
print(f"Clean lake total rows: {clean_count:,} (Guide says 5,694,410)")
assert clean_count == 5694410

how_count = con.execute("SELECT count(*) FROM read_parquet('data/real_lake/baseline_how/*.parquet')").fetchone()[0]
print(f"Baseline HOW total rows: {how_count:,} (Guide says 53,928)")
assert how_count == 53928

alerts_count = con.execute("SELECT count(*) FROM read_parquet('data/real_lake/alerts_history/*/*/*.parquet', hive_partitioning=1)").fetchone()[0]
print(f"Alerts history total rows: {alerts_count:,} (Guide says 25,655)")
assert alerts_count == 25655

print("\nALL NUMERICAL AUDITS PASSED WITH 100% PARITY!")
