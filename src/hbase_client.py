import time
from datetime import datetime
import happybase

HBASE_HOST = "localhost"
HBASE_PORT = 9090

TABLES_SCHEMA = {
    "meter_daily": {"h": dict(), "a": dict()},
    "site_window_metrics": {"w": dict()},
    "alerts": {"a": dict()}
}

def get_connection():
    return happybase.Connection(HBASE_HOST, port=HBASE_PORT)

def init_tables():
    """Initializes HBase tables according to CONTRACT.md if they do not exist."""
    connection = get_connection()
    existing_tables = [t.decode('utf-8') for t in connection.tables()]
    
    for table_name, families in TABLES_SCHEMA.items():
        if table_name not in existing_tables:
            print(f"Creating HBase table '{table_name}' with families {list(families.keys())}...")
            connection.create_table(table_name, families)
        else:
            print(f"HBase table '{table_name}' already exists.")
            
    connection.close()

def build_meter_daily_key(building_id: str, meter_type: str, date_str: str) -> bytes:
    """Row key: building_id|meter_type|yyyy-MM-dd"""
    return f"{building_id}|{meter_type}|{date_str}".encode('utf-8')

def build_site_window_key(site_id: str, meter_type: str, window_start_ts: str) -> bytes:
    """Row key: site_id|meter_type|window_start_ts"""
    return f"{site_id}|{meter_type}|{window_start_ts}".encode('utf-8')

def build_alert_key(building_id: str, epoch_ms: int = None) -> bytes:
    """
    Row key: rev(t)|building_id where rev(t) = 9999999999999 - epoch_ms (zero padded to 13 digits)
    Ensures latest alerts appear first in forward scans.
    """
    if epoch_ms is None:
        epoch_ms = int(time.time() * 1000)
    rev_t = f"{9999999999999 - epoch_ms:013d}"
    return f"{rev_t}|{building_id}".encode('utf-8')

def put_meter_reading(connection, building_id: str, meter_type: str, ts: datetime, reading: float):
    """Writes an hourly reading into meter_daily under family 'h'"""
    table = connection.table(b'meter_daily')
    date_str = ts.strftime('%Y-%m-%d')
    hour_str = f"h:{ts.strftime('%H')}"
    row_key = build_meter_daily_key(building_id, meter_type, date_str)
    
    data = {
        hour_str.encode('utf-8'): str(reading).encode('utf-8'),
        b'h:updated_at': str(time.time()).encode('utf-8')
    }
    table.put(row_key, data)

def put_alert(connection, building_id: str, ts_str: str, reading: float, threshold: float, z_score: float):
    """Writes an alert into alerts table under family 'a'"""
    table = connection.table(b'alerts')
    row_key = build_alert_key(building_id)
    data = {
        b'a:ts': ts_str.encode('utf-8'),
        b'a:reading': str(reading).encode('utf-8'),
        b'a:threshold': str(threshold).encode('utf-8'),
        b'a:z_score': str(z_score).encode('utf-8')
    }
    table.put(row_key, data)

if __name__ == "__main__":
    init_tables()
