# Big Data Healthcare Streaming Pipeline

End-to-end Big Data healthcare demo that simulates near real-time Fitbit/SEMA data ingestion, streaming processing, medallion lakehouse storage, BI serving, pipeline operations, latency benchmarking and ML model comparison.

## Problem Statement

Healthcare and wearable datasets are often collected as raw batch exports, but production analytics systems need traceable streaming ingestion, curated data layers, operational monitoring and repeatable ML experiments. This project turns a raw Fitbit-style CSV into a local data platform that demonstrates how sensor records can flow through Kafka, Spark Structured Streaming, Parquet lakehouse layers, PostgreSQL, Grafana and Streamlit.

## Key Features

- Kafka producer for replaying raw Fitbit/SEMA records as streaming events.
- Spark Structured Streaming ETL with Bronze, Silver and Gold medallion layers.
- Traceability metadata for pipeline runs and benchmark evidence.
- PostgreSQL serving layer for dashboard-ready Gold data.
- Grafana integration for BI visualization.
- Streamlit operations portal for controlling and inspecting the local demo.
- Airflow DAG for orchestration.
- ML training and comparison scripts for multiple model families.
- Benchmark script for collecting latency and availability snapshots.

## Tech Stack

| Area | Tools |
| --- | --- |
| Language | Python, PySpark |
| Streaming | Apache Kafka, Zookeeper |
| Processing | Apache Spark Structured Streaming |
| Storage | Parquet, Medallion Architecture: Bronze/Silver/Gold |
| Serving | PostgreSQL |
| Visualization | Grafana, Streamlit, Plotly |
| Orchestration | Apache Airflow |
| Packaging | Docker Compose, Dockerfile |
| ML | scikit-learn style model training/comparison scripts |

## Architecture / System Flow

```text
data/raw/*.csv
    -> src/ingestion/kafka_producer.py
    -> Kafka topic: fitbit_hourly_raw
    -> src/processing/spark_etl.py
    -> data/bronze
    -> data/silver
    -> data/gold
    -> src/processing/serving_layer.py
    -> PostgreSQL tables
    -> Grafana dashboard

data/gold + data/runs
    -> src/benchmark/run_benchmark.py
    -> data/runs/benchmark_results.csv

data/gold
    -> src/ai_model/*
    -> model comparison reports and local model artifacts
```

## Project Structure

```text
DLL/
|-- docker-compose.yml          Local Kafka, Spark, PostgreSQL, Grafana, Airflow and Streamlit stack
|-- Dockerfile.streamlit        Streamlit container image
|-- requirements.txt            Python dependencies
|-- streamlit_app.py            Pipeline operations portal
|-- dags/                       Airflow DAG definitions
|-- scripts/                    PowerShell helpers for reset, start, stop, benchmark and model training
|-- src/
|   |-- config.py               Shared project constants
|   |-- ingestion/              Kafka producer
|   |-- processing/             Spark ETL and PostgreSQL serving layer
|   |-- benchmark/              Latency benchmark collection
|   `-- ai_model/               ML training, evaluation and registry helpers
|-- data/
|   |-- raw/                    Place source CSV here locally; ignored by Git
|   |-- bronze/                 Generated Bronze Parquet output; ignored by Git
|   |-- silver/                 Generated Silver Parquet output; ignored by Git
|   |-- gold/                   Generated Gold Parquet output; ignored by Git
|   |-- checkpoints/            Spark checkpoint state; ignored by Git
|   |-- models/                 Local model artifacts; ignored by Git
|   |-- runs/                   Run metadata and benchmark output; ignored by Git
|   `-- logs/                   Runtime logs; ignored by Git
|-- docs/
|   |-- technical/              Technical documentation
|   `-- report/                 Kept Markdown summaries and interpretation notes
`-- _repo_cleanup_backup/       Local cleanup backup; ignored by Git
```

## Getting Started

### Prerequisites

- Docker Desktop or a compatible Docker Engine.
- Docker Compose v2.
- PowerShell for the helper scripts on Windows.

### Installation

1. Copy the environment template:

```powershell
Copy-Item .env.example .env
```

2. Place the source dataset at:

```text
data/raw/hourly_fitbit_sema_df_unprocessed.csv
```

The raw dataset is intentionally ignored by Git. Keep only the folder and `.gitkeep` in the repository.

3. Start the stack:

```powershell
docker compose up -d --build
```

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `POSTGRES_USER` | PostgreSQL username |
| `POSTGRES_PASSWORD` | PostgreSQL password for local demo |
| `POSTGRES_DB` | PostgreSQL database name |
| `POSTGRES_DB_URL` | SQLAlchemy URL used by serving and benchmark scripts |
| `GRAFANA_ADMIN_PASSWORD` | Grafana admin password |
| `AIRFLOW_ADMIN_USER` | Airflow admin username |
| `AIRFLOW_ADMIN_PASSWORD` | Airflow admin password |
| `AIRFLOW_ADMIN_EMAIL` | Airflow admin email |
| `JUPYTER_TOKEN` | Jupyter access token |
| `GRAFANA_URL` | Grafana URL shown in Streamlit |
| `SPARK_UI_URL` | Spark UI URL shown in Streamlit |
| `AIRFLOW_URL` | Airflow URL shown in Streamlit |

## How To Run

Start the complete local stack:

```powershell
docker compose up -d --build
```

Open the Streamlit control portal:

```text
http://localhost:8501
```

Useful service URLs:

| Service | URL |
| --- | --- |
| Streamlit | `http://localhost:8501` |
| Grafana | `http://localhost:3000` |
| Airflow | `http://localhost:8081` |
| Spark UI | `http://localhost:8080` |
| Jupyter | `http://localhost:8888` |

Run helper scripts:

```powershell
.\scripts\2_start_demo.ps1
.\scripts\4_run_benchmark.ps1
.\scripts\5_train_all_models.ps1
.\scripts\3_stop_system.ps1
```

Reset generated pipeline state:

```powershell
.\scripts\1_reset_system.ps1
```

## Screenshots

Add screenshots after running the local demo:

```text
docs/screenshots/streamlit-portal.png
docs/screenshots/grafana-dashboard.png
docs/screenshots/airflow-dag.png
docs/screenshots/spark-ui.png
```

## Technical Highlights

- Uses a medallion layout to separate raw ingestion evidence from cleaned and dashboard-ready data.
- Keeps generated datasets, checkpoints, model artifacts and runtime logs out of Git.
- Stores traceability metadata under local run outputs for audit and benchmark reporting.
- Uses Docker Compose to reproduce the full local data platform.
- Separates ingestion, processing, serving, benchmarking and ML code into focused modules.

## Challenges And Solutions

| Challenge | Solution |
| --- | --- |
| Replaying batch wearable data as a stream | Kafka producer reads the raw CSV and emits records into a local Kafka topic. |
| Keeping pipeline outputs traceable | Spark and helper scripts write medallion outputs plus run metadata. |
| Avoiding large Git commits | Generated data folders are ignored and preserved with `.gitkeep`. |
| Presenting the system clearly | Streamlit acts as an operations portal while Grafana presents BI dashboards. |

## Limitations

- This is a local demo platform, not a production healthcare system.
- The raw dataset is not committed; users must provide it locally.
- Default credentials in `.env.example` are placeholders and must be changed for any shared environment.
- Model artifacts are generated locally and intentionally excluded from Git.

## Documentation

- `docs/technical/PROJECT_DOCUMENTATION.md`
- `docs/technical/MODEL_MEDICAL_INTERPRETATION.md`
- `docs/technical/ml_models.md`
- `docs/report/TOM_TAT_HE_THONG.md`
- `README_RESEARCH.md`
- `PROJECT_CV_DETAIL.md`

## Author

Portfolio project by the repository owner. Update this section with your name, GitHub profile and contact information before publishing.
