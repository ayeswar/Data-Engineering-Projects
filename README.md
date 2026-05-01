# 🚀 End-to-End Data Pipeline (Batch + Real-Time)

A production-grade data engineering project demonstrating real-time data ingestion, batch processing, and live visualization.

## 🏗️ Architecture
- **Data Source**: Python script generating mock e-commerce transactions using `Faker`.
- **Streaming**: Apache Kafka for low-latency message ingestion.
- **Storage**: PostgreSQL (Data Warehouse) storing raw and aggregated data.
- **Orchestration**: Apache Airflow scheduling daily rollups and data quality checks.
- **Visualization**: Streamlit Dashboard with real-time Plotly charts.

## 🛠️ Tech Stack
- **Languages**: Python
- **Messaging**: Apache Kafka
- **Orchestration**: Apache Airflow
- **Database**: PostgreSQL
- **Dashboard**: Streamlit, Plotly
- **Infrastructure**: Docker & Docker Compose

## 🚀 How to Run

### 1. Prerequisites
- Docker Desktop (Running)
- Python 3.9+

### 2. Setup Infrastructure
```bash
docker-compose up -d
```

### 3. Install Python Dependencies
```bash
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
```

### 4. Start Data Flow
Open two terminals:
- **Terminal 1 (Producer)**: `python scripts/producer.py`
- **Terminal 2 (Consumer)**: `python scripts/consumer.py`

### 5. Access Dashboard
```bash
streamlit run dashboard/app.py
```
Visit `http://localhost:8501` to see the live dashboard.

### 6. Airflow DAG
Visit `http://localhost:8080` (admin/admin) to trigger the `daily_transaction_aggregation` DAG.

## 📊 Pipeline Logic
- **Real-Time**: Producer sends JSON events -> Kafka -> Consumer validates & inserts into `transactions` table.
- **Batch**: Airflow DAG runs SQL queries to aggregate data from `transactions` into `daily_category_sales`.
- **Visuals**: Streamlit monitors the count of incoming transactions and displays the aggregated sales performance.
