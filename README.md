# OmniLake — DEPI Graduation Project

![Airflow](https://img.shields.io/badge/Apache_Airflow-3.3.2-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apache-spark&logoColor=white)
![Parquet](https://img.shields.io/badge/Apache_Parquet-Snappy-4A90E2?style=for-the-badge)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)

## Team
- **Belal Salah Yaseen** (Team Leader)
- **Samia Youssef Abdelrahman**
- **Mohamed Kamal Gomaa**

## Project Overview
**OmniLake** is an end-to-end data lake pipeline built around a **Medallion Architecture** (**Bronze -> Silver -> Gold**) using **Apache Airflow 3.3.2** and **PySpark**. It ingests raw market trade datasets (such as `BTCUSDT`), cleans and normalizes them into partitioned Parquet files in the Silver layer, and aggregates analytical datasets and dimensional tables in the Gold layer.

## Architecture & Data Flow
1. **Bronze Layer:** Raw trade ingestion inputs for target symbols and trade dates.
2. **Silver Layer:** Cleaned and standardized trade records partitioned by `symbol` and `trade_date` in Snappy-compressed Parquet format under `data_lake/silver/`.
3. **Gold Layer:** Analytical fact tables and dimension datasets in Parquet format under `data_lake/gold/`, including:
   - `fct_ohlcv_1h` (and `fct_ohlcv_1h_unified`)
   - `fct_trades_daily`
   - `dim_symbol`
   - `dim_time`
4. **Orchestration:** Managed by the `omnilake_pipeline` DAG in Airflow backed by PostgreSQL and Redis.

## Technology Stack
- **Workflow Orchestration:** Apache Airflow 3.3.2 (API Server, Scheduler, DAG Processor, Triggerer, Worker)
- **Distributed Processing:** PySpark
- **Storage Format:** Apache Parquet (Snappy compression)
- **Metadata & Queue:** PostgreSQL 16 & Redis 7.2
- **Containerization & Environment:** Docker, Docker Compose, WSL2 (Ubuntu)

## Prerequisites
Before running the project locally after cloning:
- **Git**
- **Docker** and **Docker Compose** (ensure Docker Desktop / WSL2 has sufficient memory allocated for Airflow + Spark)
- **Python 3.10+** (optional, if running local scripts or inspecting Parquet outputs outside containers)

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

## Repository Structure

├── config/                     # Pipeline and runtime configuration files
├── dags/                       # Airflow DAG definitions (including omnilake_pipeline)
├── gold/                       # Gold-layer PySpark transformations (OHLCV, daily summary, dimensions)
├── notebooks/                  # Exploratory and ingestion/transformation notebooks
├── src/                        # Core pipeline modules and utilities (including Silver runner)
├── Dockerfile                  # Custom Airflow/Spark image definition
├── docker-compose.yaml         # Core orchestration stack (Airflow, Postgres, Redis)
├── spark_manager.py            # SparkSession helper configuration
└── README.md
