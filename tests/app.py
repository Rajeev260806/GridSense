import streamlit as st
import duckdb
import happybase

st.title("GridSense P0 Smoke Test")

st.header("DuckDB Test")
try:
    res = duckdb.query("SELECT count(*) FROM 'data/raw/dummy.parquet/*.parquet'").fetchone()
    st.success(f"DuckDB works! Row count from dummy.parquet: {res[0]}")
except Exception as e:
    st.error(f"DuckDB failed: {e}")

st.header("HBase Test")
try:
    connection = happybase.Connection('localhost', port=9090)
    table = connection.table('test_table')
    row = table.row(b'row1')
    if row:
        st.success(f"HBase works! Row 1 data: {row}")
    else:
        st.warning("HBase connected, but row1 not found.")
except Exception as e:
    st.error(f"HBase failed: {e}")
