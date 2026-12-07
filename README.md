
# ⚡ Real-Time Energy Consumption Monitoring (Big Data Project #11)

An end-to-end real-time big data streaming pipeline that ingests smart meter and renewable energy data, cleans and unifies streams using Apache NiFi, performs real-time aggregations and anomaly detection via Apache Spark, stores results in PostgreSQL, and visualizes live metrics using Streamlit.

## 🏗️ Architecture Pipeline
`Multi-Source Datasets (CSV/TXT)` ➔ `Python Kafka Producer` ➔ `Apache Kafka (Raw Topics)` ➔ `Apache NiFi (ETL & Schema Unification)` ➔ `Apache Kafka (clean-energy-topic)` ➔ `Apache Spark Consumer` ➔ `PostgreSQL (energy_db)` ➔ `Streamlit Live Dashboard`

## 📂 Project Files
- **`producer.py`**: Reads energy readings from 3 datasets (`HEMS`, `Smart Home`, `Household Power`) and streams JSON messages to Kafka topics.
- **`spark_consumer678.py`**: Consumes cleaned data from Kafka, computes device-level consumption metrics using Spark DataFrames, detects sudden power surges (`> 4.0 kW`), and saves records to PostgreSQL.
- **`dashboard.py`**: Real-time web dashboard built with Streamlit that queries PostgreSQL every 3 seconds to display KPIs, bar charts, and live alerts.
- **`database_schema.sql`**: SQL script to create the required PostgreSQL tables (`device_consumption` and `power_alerts`).

## 🚀 How to Run
1. Start **PostgreSQL** service and execute `database_schema.sql` inside `energy_db`.
2. Start **Apache Kafka** server (`localhost:9092`).
3. Start **Apache NiFi** and run the ETL flow (`ConsumeKafka` ➔ `Merge/Clean` ➔ `PublishKafka` to `clean-energy-topic`).
4. Run the Spark consumer: `python spark_consumer678.py`
5. Run the data producer: `python producer.py`
6. Launch the dashboard: `streamlit run dashboard.py`
