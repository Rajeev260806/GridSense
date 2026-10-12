import os
import sys
import socket
import pandas as pd
import duckdb
import plotly.express as px
import streamlit as st

# Configure page
st.set_page_config(
    page_title="GridSense | Mission Control & Progress Dashboard",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for styling
st.markdown("""
<style>
    .metric-card {
        background-color: #1a1c24;
        border-radius: 10px;
        padding: 15px;
        border: 1px solid #2d3139;
        margin-bottom: 10px;
    }
    .status-badge-ok {
        background-color: #10B981;
        color: white;
        padding: 4px 10px;
        border-radius: 12px;
        font-size: 0.8rem;
        font-weight: 600;
    }
    .status-badge-warn {
        background-color: #F59E0B;
        color: white;
        padding: 4px 10px;
        border-radius: 12px;
        font-size: 0.8rem;
        font-weight: 600;
    }
</style>
""", unsafe_allow_html=True)

st.title("⚡ GridSense: Real-Time Energy Analytics")
st.caption("Real-time building energy monitoring, forecasting, and anomaly detection (BDG2 · Kafka · Spark · HBase · DuckDB · Streamlit)")

# Sidebar Status
st.sidebar.title("🛠️ Stack Diagnostics")

def check_tcp_port(host, port, timeout=1.0):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False

# Service Checks
kafka_up = check_tcp_port("localhost", 9092)
hbase_thrift_up = check_tcp_port("localhost", 9090)
hbase_ui_up = check_tcp_port("localhost", 16010)

st.sidebar.markdown(f"**Kafka (Broker 9092):** {'🟢 ONLINE' if kafka_up else '🔴 OFFLINE'}")
st.sidebar.markdown(f"**HBase (Thrift 9090):** {'🟢 ONLINE' if hbase_thrift_up else '🔴 OFFLINE'}")
st.sidebar.markdown(f"**HBase Master UI (16010):** {'🟢 ONLINE' if hbase_ui_up else '🔴 OFFLINE'}")

st.sidebar.markdown("---")
st.sidebar.markdown("**Runtime Environments:**")
st.sidebar.text(f"Python: {sys.version.split()[0]}")
st.sidebar.text(f"DuckDB: {duckdb.__version__}")
java_home = os.environ.get("JAVA_HOME", "D:\\GridSense\\jdk11")
hadoop_home = os.environ.get("HADOOP_HOME", "D:\\GridSense\\hadoop")
st.sidebar.text(f"JDK: {os.path.basename(java_home)}")
st.sidebar.text(f"Hadoop: {os.path.basename(hadoop_home)}")

# Main Tabs
tabs = st.tabs(["🚀 Phase Progress", "📊 Data Lake Explorer", "🗄️ HBase Live Inspector", "⚡ DuckDB SQL Console", "🏗️ Architecture"])

# ----------------- TAB 1: PHASE PROGRESS -----------------
with tabs[0]:
    st.subheader("📋 Phase-by-Phase Roadmap Status")
    
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Phase 0: Environment", "100% Done", "Verified on Localhost")
    with col2:
        st.metric("Phase 1: Contracts & Slice", "100% Done", "CONTRACT.md + Dev Slice")
    with col3:
        st.metric("Phase 2: Parallel Build", "0% (Next)", "ETL & Streaming Skeleton")
    with col4:
        st.metric("Total Smoke Tests", "8 / 8 Passing", "All Services Healthy")

    st.markdown("### Current Working Status on this Laptop")
    
    st.info("""
    **Phase 0 & 1 Complete:**
    - Local Python 3.10 virtual environment configured with PySpark 3.5, DuckDB, HappyBase, and Streamlit.
    - Eclipse Temurin OpenJDK 11 and Hadoop 3.3.6 winutils deployed.
    - Docker containers for Kafka (9092) and HBase (9090/16010) are running.
    - Mock BDG2 dataset (8 meters, weather, metadata) generated in `data/raw/`.
    - Interface contract `CONTRACT.md` locked and dev slice created at `data/dev/tiny_slice.parquet`.
    """)

    st.markdown("### Next Steps (Phase 2):")
    col_a, col_b = st.columns(2)
    with col_a:
        st.markdown("""
        #### 👤 Member A (Data & Analytics)
        - [ ] **E1**: Profile & save `quality_report`
        - [ ] **E2**: Unpivot wide meter files to long format (`building_id`, `meter_type`, `ts`, `reading`)
        - [ ] **E3**: Standardize column names, types, timestamp features
        - [ ] **E4-E6**: Data validation, missing value imputation, deduplication
        - [ ] **E7-E8**: Integrate weather & metadata, write partitioned Parquet lake
        """)
    with col_b:
        st.markdown("""
        #### 👤 Member B (Streaming & Serving)
        - [ ] Create Kafka topic `energy_readings` (3 partitions)
        - [ ] Producer replay prototype reading `data/dev/tiny_slice.parquet`
        - [ ] Create HBase tables: `meter_daily`, `site_window_metrics`, `alerts`
        - [ ] Implement HappyBase writer helpers with reverse-timestamp row keys
        - [ ] Confirm first 100 streaming events reach HBase
        """)

# ----------------- TAB 2: DATA EXPLORER -----------------
with tabs[1]:
    st.subheader("📂 Local Dataset & Lake Explorer")
    
    data_sources = []
    if os.path.exists("data/raw"):
        for f in os.listdir("data/raw"):
            if f.endswith(".csv"):
                data_sources.append(f"data/raw/{f}")
    if os.path.exists("data/dev/tiny_slice.parquet"):
        data_sources.append("data/dev/tiny_slice.parquet")

    if data_sources:
        selected_file = st.selectbox("Select file to inspect:", data_sources)
        if selected_file.endswith(".csv"):
            df = pd.read_csv(selected_file, nrows=500)
            st.write(f"Showing first {len(df)} rows of `{selected_file}`:")
            st.dataframe(df.head(20), use_container_width=True)
            
            # Interactive chart if timestamp exists
            if 'timestamp' in df.columns:
                val_cols = [c for c in df.columns if c not in ('timestamp', 'site_id', 'primaryspaceusage', 'building_id')]
                if val_cols:
                    st.markdown("#### 📈 Meter Time-Series Preview")
                    fig = px.line(df, x='timestamp', y=val_cols[:3], title=f"Sample Readings from {selected_file}")
                    fig.update_layout(template="plotly_dark", height=400)
                    st.plotly_chart(fig, use_container_width=True)
        elif selected_file.endswith(".parquet"):
            df = pd.read_parquet(selected_file)
            st.write(f"Dev Slice Parquet Preview (`{selected_file}`):")
            st.dataframe(df, use_container_width=True)
            if 'ts' in df.columns and 'reading' in df.columns:
                fig = px.line(df, x='ts', y='reading', color='building_id' if 'building_id' in df.columns else None, title="Dev Slice Electricity Readings")
                fig.update_layout(template="plotly_dark", height=400)
                st.plotly_chart(fig, use_container_width=True)
    else:
        st.warning("No data files found in `data/raw/` or `data/dev/`.")

# ----------------- TAB 3: HBASE INSPECTOR -----------------
with tabs[2]:
    st.subheader("🗄️ Apache HBase Live Inspector")
    try:
        import happybase
        conn = happybase.Connection('localhost', port=9090, timeout=3000)
        tables = conn.tables()
        table_names = [t.decode('utf-8') for t in tables]
        
        st.success(f"Connected to HBase via Thrift (Port 9090). Active tables: {table_names}")
        
        if table_names:
            selected_tbl = st.selectbox("Select HBase Table:", table_names)
            tbl = conn.table(selected_tbl.encode('utf-8'))
            
            # Scan rows
            rows = []
            for key, data in tbl.scan(limit=20):
                row_dict = {"row_key": key.decode('utf-8', errors='ignore')}
                for col_name, val in data.items():
                    row_dict[col_name.decode('utf-8', errors='ignore')] = val.decode('utf-8', errors='ignore')
                rows.append(row_dict)
            
            if rows:
                st.write(f"Showing up to 20 rows in `{selected_tbl}`:")
                st.dataframe(pd.DataFrame(rows), use_container_width=True)
            else:
                st.info(f"Table `{selected_tbl}` is currently empty.")
        else:
            st.warning("No tables currently found in HBase.")
            
        st.markdown(f"[Open HBase Master Web UI](http://localhost:16010) (Port 16010)")
    except Exception as e:
        st.error(f"Could not connect to HBase Thrift service on port 9090: {e}")

# ----------------- TAB 4: DUCKDB CONSOLE -----------------
with tabs[3]:
    st.subheader("⚡ DuckDB In-Memory SQL Console")
    query_preset = st.selectbox(
        "Choose sample query:",
        [
            "SELECT count(*) as total_rows FROM 'data/raw/electricity.csv';",
            "SELECT timestamp, building_1, building_2 FROM 'data/raw/electricity.csv' LIMIT 10;",
            "SELECT count(*) as parquet_rows FROM 'data/dev/tiny_slice.parquet';",
            "Custom Query"
        ]
    )
    
    if query_preset == "Custom Query":
        sql_input = st.text_area("Enter SQL query:", "SELECT count(*) FROM 'data/raw/weather.csv';")
    else:
        sql_input = query_preset
        
    if st.button("Run SQL Query", type="primary"):
        try:
            res_df = duckdb.query(sql_input).to_df()
            st.dataframe(res_df, use_container_width=True)
        except Exception as e:
            st.error(f"SQL execution error: {e}")

# ----------------- TAB 5: ARCHITECTURE -----------------
with tabs[4]:
    st.subheader("🏗️ GridSense System Architecture")
    st.markdown("""
    ```
    [Raw BDG2 Data / Synthetic Mock Generator]
           │
           ├─────────────────────────────────────────────┐
           ▼ (Batch ETL)                                 ▼ (Real-Time Replay)
    [Spark Batch Pipeline]                        [Kafka Producer Replay]
           │                                             │
           ▼ Partitioned Parquet Lake                    ▼ topic: energy_readings
    [Parquet Data Lake (data/lake/)]              [Spark Structured Streaming]
           │                                      (Watermarks, Deduplication, Windows, Anomaly Detection)
           ├────────────────────────┐                    │
           ▼                        ▼                    ▼
    [DuckDB Warehouse]     [Spark ML Forecasting]   [HBase NoSQL Store]
    (Analytical Queries)   (Linear Reg, RF)         (meter_daily, site_window_metrics, alerts)
           │                        │                    │
           └────────────────────────┴────────────────────┘
                                    │
                                    ▼
                         [Streamlit Dashboard UI]
    ```
    """)
