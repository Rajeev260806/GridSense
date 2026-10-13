import os
import duckdb
import happybase
import pandas as pd

def test_v5_cold_storage_and_dead_letter():
    """
    Verification Check V5:
    Produced events are properly segregated into:
    - valid cold storage events
    - invalid dead-letter records
    """
    con = duckdb.connect()
    
    # Verify dead letter events exist and contain invalid/null/negative records
    dead_letter_files = os.listdir("data/cold/dead_letter")
    assert len(dead_letter_files) > 0, "No dead-letter parquet files found"
    
    df_dl = con.execute("SELECT * FROM read_parquet('data/cold/dead_letter/*.parquet')").df()
    assert len(df_dl) > 0, "Dead-letter table is empty"
    # Every dead-letter event should violate validity (reading is null or < 0 or field is null)
    invalid_cond = (
        df_dl["event_id"].isna() |
        df_dl["building_id"].isna() |
        df_dl["meter_type"].isna() |
        df_dl["ts"].isna() |
        df_dl["reading"].isna() |
        (df_dl["reading"] < 0)
    )
    assert invalid_cond.all(), "Non-invalid events found in dead-letter queue!"
    
    # Verify valid cold storage events exist and are all strictly valid
    valid_files = os.listdir("data/cold/events")
    assert len(valid_files) > 0, "No valid events parquet files found"
    
    df_val = con.execute("SELECT * FROM read_parquet('data/cold/events/*.parquet')").df()
    assert len(df_val) > 0, "Valid events table is empty"
    assert (df_val["reading"] >= 0).all(), "Negative readings found in valid storage!"
    assert df_val["event_id"].notna().all(), "Null event_id found in valid storage!"
    
    con.close()
    print(f"V5 PASS: Segregation verified: {len(df_val)} valid events, {len(df_dl)} dead-letter events.")

def test_v6_hbase_meter_daily_integrity():
    """
    Verification Check V6:
    Valid readings in cold storage match corresponding HBase 'meter_daily' cells.
    """
    con = duckdb.connect()
    df_val = con.execute("SELECT * FROM read_parquet('data/cold/events/*.parquet') LIMIT 50").df()
    con.close()
    
    connection = happybase.Connection("localhost", port=9090)
    table = connection.table(b"meter_daily")
    
    matched = 0
    for _, row in df_val.iterrows():
        b_id = str(row["building_id"])
        m_type = str(row["meter_type"])
        ts_str = str(row["ts"])
        date_str = ts_str[:10]
        hour_col = f"h:{ts_str[11:13]}".encode("utf-8")
        
        row_key = f"{b_id}|{m_type}|{date_str}".encode("utf-8")
        hbase_row = table.row(row_key)
        assert hour_col in hbase_row, f"Hour column {hour_col} missing in HBase for key {row_key}"
        
        hbase_val = float(hbase_row[hour_col].decode("utf-8"))
        assert abs(hbase_val - float(row["reading"])) < 1e-4, f"Mismatch: HBase={hbase_val} vs Parquet={row['reading']}"
        matched += 1
        
    connection.close()
    print(f"V6 PASS: Verified {matched} HBase meter_daily cells match cold Parquet storage.")

def test_v7_hbase_site_window_metrics():
    """
    Verification Check V7:
    HBase 'site_window_metrics' contains sliding window aggregations with required column qualifiers.
    """
    connection = happybase.Connection("localhost", port=9090)
    table = connection.table(b"site_window_metrics")
    
    rows = list(table.scan(limit=20))
    assert len(rows) > 0, "site_window_metrics has no rows"
    
    for row_key, data in rows:
        key_str = row_key.decode("utf-8")
        parts = key_str.split("|")
        assert len(parts) == 3, f"Unexpected row key structure: {key_str}"
        assert b"w:avg" in data, f"Missing w:avg in {key_str}"
        assert b"w:max" in data, f"Missing w:max in {key_str}"
        assert b"w:sum" in data, f"Missing w:sum in {key_str}"
        assert b"w:count" in data, f"Missing w:count in {key_str}"
        assert b"w:window_end" in data, f"Missing w:window_end in {key_str}"
        
        avg_val = float(data[b"w:avg"].decode("utf-8"))
        max_val = float(data[b"w:max"].decode("utf-8"))
        count_val = int(data[b"w:count"].decode("utf-8"))
        assert avg_val <= max_val + 1e-4, f"Avg ({avg_val}) exceeded Max ({max_val})"
        assert count_val > 0, f"Count must be positive"
        
    connection.close()
    print(f"V7 PASS: Verified {len(rows)} HBase site_window_metrics sliding window rows.")

if __name__ == "__main__":
    test_v5_cold_storage_and_dead_letter()
    test_v6_hbase_meter_daily_integrity()
    test_v7_hbase_site_window_metrics()
