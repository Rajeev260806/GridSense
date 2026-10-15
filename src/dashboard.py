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
        st.metric("Phase 0 & 1", "100% Done", "Setup & CONTRACT.md")
    with col2:
        st.metric("Phase 2: Lake & Stream", "100% Done", "ETL & Kafka/HBase Skeleton")
    with col3:
        st.metric("Phase 3: Core Pipelines", "100% Done", "Warehouse, SQL & Streaming Q1/Q2")
    with col4:
        st.metric("Smoke Tests", "8 / 8 Passing", "6 sync, 2 via dedicated test suites")

    st.markdown("### Current Working Status on this Workstation")
    
    st.info("""
    **Phase 0, 1, 2 & 3 Complete & Verified:**
    - Local Python 3.10 virtual environment configured with PySpark 3.5, DuckDB, HappyBase, and Streamlit.
    - Docker containers for Kafka (9092) and HBase (9090/16010) are active and verified.
    - **Data Lakehouse**: Partitioned Parquet lake in `data/lake/` (mock dev) and `data/real_lake/` with precomputed aggregates (`agg_building_daily`, `agg_site_hourly`, `baseline_how`).
    - **ML Forecasting Subset**: 150 buildings audited for $\ge 95\%$ valid hourly readings in 2016 electricity ($\ge 8,345/8,784$ hrs) across 16 balanced sites (cap $\le 22$).
    - **Multi-Meter Lake Extras (Option A)**: 8 Panther irrigation buildings ($\ge 95\%$ completeness in 2016 & 2017) added as lake-only extras bringing the data lake to **17 sites** and **158 total buildings** (out of **19 BDG2 sites**), giving all 8 meter types real physical representation (5,694,410 raw non-null meter readings counted directly from the BDG2 CSV files).
    - **Streaming Engine**: Query 1 (watermark deduplication, dead-letter, cold storage, HBase `meter_daily`) and Query 2 (6h sliding window to HBase `site_window_metrics`) passing verification checks V5–V7.
    """)

    st.markdown("### Next Steps (Phase 4: Intelligence & ML Forecasting):")
    col_a, col_b = st.columns(2)
    with col_a:
        st.markdown("""
        #### 📊 Forecasting & Modeling
        - [ ] **M1**: Train Linear Regression baseline on 2016 electricity with lag features (`lag_1`, `lag_24`, `lag_168`).
        - [ ] **M2**: Train Random Forest regressor with hyperparameter tuning on 150 ML subset buildings.
        - [ ] **M3**: Evaluate 2017 test predictions (MAE, RMSE, MAPE) against persistence and yesterday baselines.
        - [ ] **M4**: Save model predictions to `predictions` lake table.
        """)
    with col_b:
        st.markdown("""
        #### 🚨 Anomaly Detection & Live Alerting
        - [ ] **S1**: Implement real-time z-score anomaly scoring in Spark Structured Streaming against `baseline_how`.
        - [ ] **S2**: Detect consumption spikes and sudden zero drops, emitting alerts to HBase `alerts` table.
        - [ ] **S3**: Test HBase newest-first query performance using reverse-timestamp row keys (`rev(t)|building_id`).
        - [ ] **S4**: Connect Streamlit live dashboard to stream HBase alerts in real time.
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
