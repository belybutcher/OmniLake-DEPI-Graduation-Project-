# OmniLake — Hybrid Batch & Streaming Lakehouse on Azure (DEPI Graduation Project)

![Airflow](https://img.shields.io/badge/Apache_Airflow-3.3.2-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-Streaming-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apache-spark&logoColor=white)
![Azure](https://img.shields.io/badge/Azure_ADLS_Gen2_%26_Databricks-0078D4?style=for-the-badge&logo=microsoft-azure&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-Experiment_Tracking-0194E2?style=for-the-badge&logo=mlflow&logoColor=white)
![Parquet](https://img.shields.io/badge/Apache_Parquet-Snappy-4A90E2?style=for-the-badge)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)

## Team
- **Belal Salah Yaseen** (Team Leader)
- **Samia Youssef Abdelrahman**
- **Mohamed Kamal Gomaa**

---

## Project Overview
**OmniLake** is an end-to-end hybrid data lakehouse built for the **Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track**. It combines a **Local Medallion Pipeline** (`Bronze -> Silver -> Gold`) orchestrated with **Apache Airflow 3.3.2**, **PySpark**, and **Apache Kafka** (Docker Compose on WSL2) with an **Azure Cloud Lakehouse** built on **ADLS Gen2**, **Azure Databricks**, **Unity Catalog**, and **MLflow**, delivering governed SQL tables, directional ML predictions, and **analyst-ready CSV exports**.

---

## End-to-End Architecture & Data Flow

### 1. Local Architecture (Docker Compose / WSL2)
1. **Batch Medallion Pipeline (`Airflow 3.3.2` + `PySpark`):**
   - **Bronze Layer:** Raw market trade ingestion inputs (`BTCUSDT`).
   - **Silver Layer:** Cleaned and standardized trade records partitioned by `symbol` and `trade_date` in Snappy-compressed Parquet format under `data_lake/silver/`.
   - **Gold Layer:** Analytical fact and dimension datasets in Parquet format under `data_lake/gold/`, including:
     - `fct_ohlcv_1h` (and `fct_ohlcv_1h_unified`)
     - `fct_trades_daily`
     - `dim_symbol`
     - `dim_time`
   - **Orchestration:** Managed by the `omnilake_pipeline` DAG in Airflow backed by PostgreSQL 16 and Redis 7.2.
2. **Real-Time / Replay Streaming Ingestion (`Binance WebSocket` + `Apache Kafka`):**
   - Streams `BTCUSDT` trades through **Apache Kafka** into partitioned local Silver Parquet batches under:
     `data_lake/streaming/silver/symbol=BTCUSDT/trade_date=2026-12-04/`
3. **Local Analyst-Ready BI Exports (`bi_exports/ready/`):**
   - Pre-aggregated CSV datasets exported from Azure Databricks and downloaded locally via **Azure CLI** for direct analyst use (Power BI, Excel, SQL):
     - `bi_exports/ready/btcusdt_hourly_2026_09_01.csv`
     - `bi_exports/ready/btcusdt_daily_2026_09_01.csv`
     - `bi_exports/ready/btcusdt_streaming_ml_2026_12_04.csv`

### 2. Azure Cloud Architecture (`omnilakedepi2026` / Container `omnilake`)
1. **Azure Data Lake Storage Gen2 (`abfss://omnilake@omnilakedepi2026.dfs.core.windows.net`):**
   - **Batch Path (`2026-09-01`):**
     - `silver/symbol=BTCUSDT/trade_date=2026-09-01/`
     - `gold/symbol=BTCUSDT/trade_date=2026-09-01/hourly` & `daily`
   - **Streaming & ML Path (`2026-12-04`):**
     - `streaming/silver/symbol=BTCUSDT/trade_date=2026-12-04/`
     - `streaming/gold/symbol=BTCUSDT/trade_date=2026-12-04/`
     - `streaming/ml_predictions/symbol=BTCUSDT/trade_date=2026-12-04/`
   - **BI Exports Staging (`bi_exports/btcusdt/`):**
     - `hourly_csv`, `daily_csv`, and `streaming_ml_csv`
2. **Azure Databricks & Unity Catalog Governance (`omnilake_catalog.btcusdt_lakehouse`):**
   - Computes hourly/daily aggregations, **VWAP**, price ranges, and timestamps via PySpark & Spark SQL.
   - Registers external SQL tables in **Unity Catalog**:
     - `silver_btcusdt_trades`
     - `gold_btcusdt_hourly`
     - `gold_btcusdt_daily`
     - `streaming_gold_btcusdt`
     - `streaming_ml_predictions_btcusdt`
3. **Streaming Machine Learning & MLflow Tracking:**
   - Engineers rolling price/volume features (`price_chg_pct`, `roll5_price_avg`, `roll5_qty_sum`, `quote_base_ratio`).
   - Trains a directional `RandomForestClassifier` (`target_up`, `pred_up`, `pred_prob_up`).
   - Logs parameters, metrics, and model artifacts in **MLflow** under experiment `OmniLake_BTCUSDT_Streaming_ML` (run: `rf_directional_baseline_2026_12_04`).

---

## Technology Stack
- **Workflow Orchestration:** Apache Airflow 3.3.2 (API Server, Scheduler, DAG Processor, Triggerer, Worker)
- **Streaming & Messaging:** Binance WebSocket, Apache Kafka
- **Distributed & Cloud Processing:** PySpark, Spark SQL, Azure Databricks
- **Cloud Storage & Governance:** Azure Data Lake Storage Gen2 (ADLS Gen2), Unity Catalog, Azure CLI
- **Machine Learning & MLOps:** scikit-learn (`RandomForestClassifier`), MLflow, Pandas, NumPy
- **Storage Format:** Apache Parquet (Snappy compression), Analyst-Ready CSV
- **Metadata & Queue:** PostgreSQL 16 & Redis 7.2
- **Containerization & Environment:** Docker, Docker Compose, WSL2 (Ubuntu)

---

## Prerequisites
Before running the project locally after cloning:
- **Git**
- **Docker** and **Docker Compose** (ensure Docker Desktop / WSL2 has sufficient memory allocated for Airflow + Spark)
- **Python 3.10+** (for running streaming scripts or inspecting Parquet/CSV outputs outside containers)
- **Azure CLI (`az`)** (optional, required only for uploading to ADLS Gen2 or downloading `bi_exports/ready/`)

---

## Local Setup & Execution Guide for Linux / WSL2

### 1. Clone the Repository
``` bash
git clone [https://github.com/belybutcher/OmniLake-DEPI-Graduation-Project-.git](https://github.com/belybutcher/OmniLake-DEPI-Graduation-Project-.git)
cd OmniLake-DEPI-Graduation-Project-
```

### 2. Configure Environment File (.env)
``` bash
 cp .env.example .env 2>/dev/null || true
```

### 3. Start the Stack with Docker Compose (Airflow Postgres Redis)
``` bash
docker compose up -d
docker compose ps
```
### 4. Verify DAGs & Run omnilake_pipeline
``` bash
docker exec omnilake-depi-graduation-project--airflow-scheduler-1 airflow dags list-import-errors
```
### 5. Verify Silver & Gold Parquet Outputs

Open Airflow interface on:http://localhost:8080 and run omnilake_pipeline
Then check the resulting Parquet files in Silver and Gold:

``` bash
find data_lake/silver data_lake/gold -type f -name "*.parquet" | sort
```
## 6. Stop Services
```bash
docker compose down
```




## Local Setup & Execution Guide for Windows
### 1. Clone the Repository
``` bash
git clone https://github.com/belybutcher/OmniLake-DEPI-Graduation-Project-.git
cd OmniLake-DEPI-Graduation-Project-
```

### 2. Configure Environment File (.env)
``` bash
if (Test-Path ".env.example") { Copy-Item ".env.example" ".env" -Force }
```
### 3. Start the Stack with Docker Compose (Airflow Postgres Redis)

``` bash
docker compose up -d
docker compose ps
```
### 4. Verify DAGs & Run omnilake_pipeline
``` bash
docker exec omnilake-depi-graduation-project--airflow-scheduler-1 airflow dags list-import-errors
```
### 5. Verify Silver & Gold Parquet Outputs

Open Airflow interface on:http://localhost:8080 and run omnilake_pipeline
Then check the resulting Parquet files in Silver and Gold:

``` bash
Get-ChildItem -Path "data_lake\silver","data_lake\gold" -Recurse -Filter "*.parquet" | Select-Object -ExpandProperty FullName
```

## 6. Stop Services
```bash
docker compose down
```

├── bi_exports/                 # Downloaded analyst-ready CSV deliverables (bi_exports/ready/)
├── config/                     # Pipeline and runtime configuration files
├── dags/                       # Airflow DAG definitions (including omnilake_pipeline)
├── data_lake/                  # Local Medallion & streaming Parquet layers (silver, gold, streaming)
├── gold/                       # Gold-layer PySpark transformations (OHLCV, daily summary, dimensions)
├── notebooks/                  # Exploratory, Databricks, Unity Catalog & MLflow notebooks
├── src/                        # Core pipeline modules and utilities (Silver runner & streaming scripts)
├── Dockerfile                  # Custom Airflow/Spark image definition
├── docker-compose.yaml         # Core orchestration stack (Airflow, Postgres, Redis)
├── spark_manager.py            # SparkSession helper configuration
└── README.md

<img width="2688" height="1512" alt="Depifinalinfo" src="https://github.com/user-attachments/assets/c166abfe-5bd7-4d41-819e-0c72e15e7c2f" />

