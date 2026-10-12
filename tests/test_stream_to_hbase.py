import happybase

def verify_hbase():
    print("=== Verifying HBase Table 'meter_daily' ===")
    conn = happybase.Connection("localhost", port=9090)
    table = conn.table(b"meter_daily")
    
    rows = list(table.scan(limit=20))
    print(f"Total scanned rows in meter_daily: {len(rows)}")
    
    if len(rows) > 0:
        for key, data in rows:
            print(f"\nRow Key: {key.decode('utf-8')}")
            for col, val in data.items():
                print(f"  {col.decode('utf-8')}: {val.decode('utf-8')}")
        print("\nSUCCESS: Events verified in HBase table 'meter_daily'!")
    else:
        raise Exception("FAIL: No rows found in 'meter_daily'!")
        
    conn.close()

if __name__ == "__main__":
    verify_hbase()
