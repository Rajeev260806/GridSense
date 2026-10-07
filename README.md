# GridSense

## Environment Stack

- **Python**: 3.10
- **JDK**: 11
- **Spark**: 3.5.0 (Package: `spark-sql-kafka-0-10_2.12:3.5.0`)
- **Kafka**: 3.6.1 (KRaft, single broker)
- **HBase**: 2.5.6 (Standalone)
- **Python Packages**:
  - happybase
  - duckdb
  - streamlit
  - pandas
  - pyarrow
  - plotly
  - kafka-python

## Runtime
- **Docker** (Recommended for reproducible local setup, ensuring Spark, Kafka, and HBase run consistently)
- RAM: 16 GB recommended

## Setup Instructions
1. Run `docker-compose up -d` to start the Kafka broker and HBase standalone.
2. Ensure you have the Python dependencies installed: `pip install -r requirements.txt`.
