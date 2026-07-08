# Project Detail for CV - Big Data Healthcare Pipeline

## 1. Ten project

**Big Data Healthcare Pipeline - Near Real-time Fitbit/SEMA Data Engineering and ML Demo**

Ten goi ngan gon co the dung trong CV:

- Big Data Healthcare Streaming Pipeline
- Real-time Fitbit Data Pipeline with Kafka, Spark, PostgreSQL and Grafana
- End-to-End Healthcare Data Engineering Platform with ML Model Comparison

## 2. Tom tat ngan gon de dua vao CV

Project xay dung mot he thong xu ly du lieu suc khoe gan thoi gian thuc tu bo du lieu Fitbit/SEMA. He thong mo phong luong du lieu tu file CSV raw vao Kafka, xu ly bang Spark Structured Streaming, luu du lieu theo mo hinh Medallion Architecture gom Bronze, Silver, Gold, dong bo du lieu Gold sang PostgreSQL de truc quan hoa tren Grafana, dong thoi cung cap cong Streamlit de dieu khien pipeline, theo doi traceability, chay benchmark latency va huan luyen nhieu mo hinh Machine Learning tren tang Gold.

## 3. Mo ta project chi tiet

Day la mot project demo Big Data end-to-end chay local bang Docker Compose. Muc tieu cua project la mo phong cach mot pipeline du lieu suc khoe co the duoc thiet ke trong moi truong thuc te: du lieu thiet bi deo duoc phat sinh lien tuc, di qua message broker, duoc xu ly streaming, duoc chia thanh cac tang du lieu co muc dich ro rang, sau do phuc vu dashboard va Machine Learning.

Project khong chi dung lai o viec doc file CSV va ve chart. He thong co day du cac thanh phan cua mot data platform thu nho:

- **Data ingestion**: doc du lieu Fitbit/SEMA tu CSV va phat tung record vao Kafka topic.
- **Streaming processing**: Spark Structured Streaming doc Kafka, parse JSON va xu ly theo micro-batch.
- **Data lakehouse layers**: ghi du lieu ra Bronze, Silver va Gold bang Parquet.
- **Serving layer**: dong bo du lieu Gold vao PostgreSQL de phuc vu dashboard.
- **Visualization**: Grafana ket noi PostgreSQL de hien thi du lieu phan tich.
- **Web operation portal**: Streamlit lam giao dien dieu khien pipeline, xem trang thai, xem du lieu, traceability, benchmark va ML.
- **Workflow orchestration**: Airflow DAG dieu phoi cac task kiem tra source data, chay Kafka producer va Spark ETL.
- **Machine Learning**: train va so sanh nhieu model tren du lieu Gold, luu artifact, metrics va model comparison.
- **Benchmark and traceability**: ghi metadata cho tung run, event log, benchmark latency va lien ket model run voi pipeline run.

## 4. Bai toan va boi canh

Project mo phong bai toan xu ly du lieu suc khoe tu thiet bi Fitbit. Du lieu goc la dataset Fitbit/SEMA co cac truong lien quan den:

- thong tin user,
- ngay va gio ghi nhan,
- buoc chan,
- calories,
- khoang cach,
- thoi luong van dong,
- nhip tim,
- thoi luong ngu,
- BMI,
- mot so chi so cam xuc hoac trang thai tu SEMA.

Trong thuc te, du lieu tu wearable devices co tinh chat lien tuc theo thoi gian. Vi vay project chon kien truc streaming thay vi batch-only:

```text
Raw CSV -> Kafka -> Spark Structured Streaming -> Bronze/Silver/Gold
        -> PostgreSQL -> Grafana
        -> Streamlit portal
        -> Machine Learning model comparison
```

Nhan `Health_Risk_Level` trong project la nhan mo phong ky thuat, khong phai chan doan y khoa. Project tap trung vao nang luc Data Engineering, Big Data pipeline, monitoring, traceability va ML workflow.

## 5. Kien truc tong the

### 5.1. So do luong du lieu

```text
data/raw/hourly_fitbit_sema_df_unprocessed.csv
        |
        v
src/ingestion/kafka_producer.py
        |
        v
Kafka topic: fitbit_hourly_raw
        |
        v
src/processing/spark_etl.py
        |
        +--> data/bronze/*.parquet
        +--> data/silver/*.parquet
        +--> data/gold/*.parquet
        |
        v
src/processing/serving_layer.py
        |
        v
PostgreSQL table: gold_health_data
        |
        v
Grafana dashboard
```

Song song voi luong du lieu chinh:

```text
Gold layer
   |
   +--> src/ai_model/train_model.py
   |       +--> data/models/model_runs.jsonl
   |       +--> data/models/latest_model_summary.json
   |       +--> data/models/<model>/<model_run_id>/spark_model
   |
   +--> src/ai_model/compare_models.py
   |       +--> data/models/model_comparison.csv
   |       +--> docs/report/model_comparison_summary.md
   |
   +--> src/benchmark/run_benchmark.py
           +--> data/runs/benchmark_results.csv
```

### 5.2. Cac service Docker

Project dung `docker-compose.yml` de chay cac service:

| Service | Vai tro |
| --- | --- |
| `dll-zookeeper` | Quan ly metadata cho Kafka |
| `dll-kafka` | Message broker, nhan raw event tu producer |
| `dll-spark-master` | Spark master, chay Spark Structured Streaming job |
| `dll-spark-worker` | Spark worker xu ly task |
| `dll-jupyter` | Moi truong Python/PySpark de chay producer, serving layer, ML va benchmark |
| `dll-postgres` | Database serving layer, luu bang `gold_health_data` |
| `dll-grafana` | Dashboard truc quan hoa du lieu |
| `dll-airflow` | Orchestrator, chay DAG pipeline |
| `dll-streamlit` | Web portal dieu khien va trinh bay demo |

## 6. Cong nghe su dung

### 6.1. Data Engineering

- **Apache Kafka**: dung lam message broker cho raw events.
- **Apache Spark Structured Streaming**: xu ly stream theo micro-batch.
- **Parquet**: dinh dang luu tru cho Bronze, Silver va Gold.
- **Medallion Architecture**: chia du lieu thanh cac tang Bronze, Silver, Gold.
- **PostgreSQL**: serving database cho dashboard.
- **SQLAlchemy**: ghi du lieu tu Pandas vao PostgreSQL.
- **Airflow**: orchestration cho pipeline tasks.

### 6.2. Backend, scripting va automation

- **Python 3.11**: ngon ngu chinh.
- **Pandas**: doc CSV, doc Parquet, xu ly dataframe cho serving, ML va benchmark.
- **PySpark**: xu ly du lieu streaming va transformation lon.
- **PowerShell scripts**: reset, start, stop, benchmark, train all models.
- **Docker Compose**: dong goi va khoi dong toan bo he sinh thai local.

### 6.3. Visualization va web demo

- **Streamlit**: xay dung web portal.
- **Plotly**: ve chart trong Streamlit.
- **Grafana**: dashboard giam sat va truc quan hoa du lieu.

### 6.4. Machine Learning

- **Spark MLlib**: train va danh gia model tren Spark DataFrame.
- **Spark ML persistence**: luu model artifact bang `.write().save()` thay vi file `.pkl`.
- **Spark Random Forest, Spark Logistic Regression, Spark One-vs-Rest Logistic Regression, Spark Decision Tree, Spark Multilayer Perceptron**.
- **Spark MulticlassClassificationEvaluator**: tinh accuracy, weighted precision, weighted recall va F1.

## 7. Cau truc thu muc quan trong

```text
DLL/
|-- docker-compose.yml
|-- Dockerfile.streamlit
|-- requirements.txt
|-- streamlit_app.py
|-- README.md
|-- README_RESEARCH.md
|-- MO_WEB_NHANH.md
|
|-- dags/
|   `-- fitbit_pipeline_dag.py
|
|-- scripts/
|   |-- 1_reset_system.ps1
|   |-- 2_start_demo.ps1
|   |-- 3_stop_system.ps1
|   |-- 4_run_benchmark.ps1
|   |-- 5_train_all_models.ps1
|   |-- 6_open_demo_urls.ps1
|   `-- initialize_data_folders.ps1
|
|-- src/
|   |-- config.py
|   |-- ingestion/
|   |   `-- kafka_producer.py
|   |-- processing/
|   |   |-- spark_etl.py
|   |   `-- serving_layer.py
|   |-- ai_model/
|   |   |-- train_model.py
|   |   |-- compare_models.py
|   |   |-- evaluate_models.py
|   |   |-- model_registry.py
|   |   `-- utils.py
|   `-- benchmark/
|       `-- run_benchmark.py
|
|-- data/
|   |-- raw/
|   |-- bronze/
|   |-- silver/
|   |-- gold/
|   |-- models/
|   |-- runs/
|   |-- logs/
|   `-- checkpoints/
|
`-- docs/
    |-- technical/
    |-- report/
    `-- references/
```

## 8. Chi tiet tung module

### 8.1. `src/config.py`

File cau hinh trung tam cho pipeline:

- Tu dong nhan biet moi truong chay local hay trong container.
- Cau hinh `DATA_DIR`.
- Cau hinh duong dan dataset raw.
- Cau hinh Kafka bootstrap server va topic.
- Dinh nghia danh sach top users duoc chon de stream demo.

Diem dang dua vao CV:

- Thiet ke config co kha nang chay ca local va trong Docker container.
- Tach cau hinh chung de cac module ingestion, processing va ML dung lai.

### 8.2. `src/ingestion/kafka_producer.py`

Module ingestion co nhiem vu:

- Doc file CSV raw tu `data/raw/hourly_fitbit_sema_df_unprocessed.csv`.
- Loc cac user demo theo danh sach `TOP_7_USERS`.
- Sap xep du lieu theo `date`, `hour` va thu tu user de mo phong dong thoi gian.
- Chuyen tung dong thanh JSON record.
- Gui message vao Kafka topic `fitbit_hourly_raw`.
- Co pacing giua tung record va giua tung simulated hour de tao cam giac real-time.

Cac diem ky thuat:

- Dung `KafkaProducer` voi JSON serializer.
- Xu ly gia tri null truoc khi serialize.
- Co bien moi truong de dieu chinh toc do stream:
  - `STREAM_DELAY_SECONDS`
  - `SIMULATED_HOUR_DELAY_SECONDS`
- Neu dataset co cot `date` va `hour`, producer group theo tung gio mo phong.

Gia tri CV:

- Implemented a Kafka-based streaming ingestion module that converts historical Fitbit CSV records into ordered near real-time JSON events.
- Simulated time-series streaming behavior by grouping records by date/hour and controlling producer pacing.

### 8.3. `src/processing/spark_etl.py`

Day la module xu ly du lieu chinh. Spark Structured Streaming doc message tu Kafka, parse JSON theo schema lay tu CSV raw, sau do xu ly moi micro-batch qua 3 tang:

#### Bronze layer

Bronze ghi du lieu gan raw nhat:

- Doc record tu Kafka.
- Parse JSON thanh schema dataframe.
- Ghi batch vao `data/bronze` duoi dang Parquet.

Muc dich:

- Luu lai du lieu dau vao gan voi raw event.
- Tao tang audit va replay neu can.

#### Silver layer

Silver la tang lam sach va chuan hoa:

- Rename cac cot khong thuan tien:
  - `bmi` -> `BMI`
  - `TENSE/ANXIOUS` -> `TENSE_ANXIOUS`
  - `RESTED/RELAXED` -> `RESTED_RELAXED`
  - `WORK/SCHOOL` -> `WORK_SCHOOL`
- Drop cac cot khong can cho demo.
- Chuan hoa BMI, vi du gia tri `<19` duoc chuyen thanh `18.9`.
- Chuyen `sleep_duration` tu milliseconds sang gio.
- Fill missing cho cac cot van dong nhu `steps`, `calories`, `distance`, `active_minutes`.
- Impute median theo tung user cho cac cot nhu `bpm`, `resting_hr`, `sleep_duration`.

Muc dich:

- Tao dataset sach hon de phan tich, dashboard va ML.
- Giam loi do schema khong dong nhat va missing values.

#### Gold layer

Gold la tang phan tich:

- Tinh `activity_score = steps + calories`.
- Tao nhan mo phong `Health_Risk_Level` bang cach chia activity score thanh 3 nhom.
- Tinh anomaly level cho `steps` va `bpm` theo z-score tren tung user:
  - `normal`
  - `green_minor`
  - `yellow_moderate`
  - `red_critical`
- Ghi ra `data/gold` duoi dang Parquet.

Muc dich:

- Tao du lieu da san sang cho dashboard, benchmark va Machine Learning.
- Cung cap feature/label cho phan tich risk demo.

Gia tri CV:

- Built Spark Structured Streaming ETL that transforms Kafka events into Bronze, Silver and Gold Parquet layers.
- Implemented data cleansing, schema normalization, user-level median imputation, simulated risk label generation and anomaly scoring.

### 8.4. `src/processing/serving_layer.py`

Serving layer phu trach dua Gold data vao database:

- Doc Parquet tu `data/gold`.
- Ket noi PostgreSQL bang SQLAlchemy.
- Ghi dataframe vao table `gold_health_data`.
- Doc run metadata tu `data/runs/RUN_*.json` neu co.
- Ghi metadata vao table `pipeline_runs`.

Muc dich:

- Tach tang data lake va tang serving.
- Cho phep Grafana query du lieu tu PostgreSQL thay vi doc file Parquet truc tiep.

Gia tri CV:

- Designed a serving layer that publishes curated Gold data into PostgreSQL for BI dashboards.
- Automated synchronization between data lake output and dashboard database.

### 8.5. `dags/fitbit_pipeline_dag.py`

Airflow DAG co ten `fitbit_medallion_pipeline`, gom cac task:

1. `check_source_data`: kiem tra dataset raw ton tai trong container.
2. `run_kafka_producer`: chay Kafka producer trong Jupyter container.
3. `run_spark_etl`: chay Spark submit tren Spark master.

Dependency:

```text
check_source_data >> [run_kafka_producer, run_spark_etl]
```

Gia tri CV:

- Created an Airflow DAG to orchestrate source validation, streaming producer startup and Spark ETL execution.
- Integrated Airflow with Docker containers using BashOperator and `docker exec`.

### 8.6. `streamlit_app.py`

Day la web portal chinh cua project. Streamlit khong chi la UI hien thi, ma con la lop operation de dieu khien demo.

Cac trang chinh:

| Trang | Chuc nang |
| --- | --- |
| Tong quan he thong | Xem kien truc, KPI va trang thai service |
| Dieu khien pipeline | Start, stop, reset pipeline |
| Du lieu Medallion | Xem Bronze, Silver, Gold, row count, file count, sample data |
| Dashboard Grafana | Nhung Grafana dashboard va sync Gold sang PostgreSQL |
| Traceability | Xem run_id, data versions, model runs va event logs |
| Benchmark | Chay va xem latency snapshot |
| Machine Learning | Chon model, train selected hoặc train all |
| So sanh mo hinh | So sanh accuracy, macro F1, artifact path |
| Bao cao & Ket luan demo | Tao noi dung tong ket va kich ban demo |

Cac chuc nang ky thuat trong Streamlit:

- Kiem tra Docker engine.
- Kiem tra container co dang running khong.
- Kiem tra file dataset trong container.
- Chay command Docker tu web portal.
- Stop stale processes de tranh pipeline bi treo.
- Ghi event log vao `data/logs/pipeline_events.log`.
- Tao `run_id` moi cho tung lan start demo.
- Luu metadata run vao `data/runs`.
- Clear cache khi du lieu thay doi.
- Nhung Grafana bang iframe.
- Hien thi chart bang Plotly.
- Train model tu giao dien.
- Chay benchmark tu giao dien.
- Hien thi loi va log co nut copy.

Gia tri CV:

- Developed an operational Streamlit portal for controlling a local Big Data pipeline, monitoring services, inspecting data layers, training ML models and presenting demo results.
- Added run metadata, event logging, diagnostics and user-facing error logs to improve traceability and demo reliability.

### 8.7. `src/ai_model/model_registry.py`

Module nay dong vai tro registry cho cac model. Moi model duoc mo ta bang `ModelSpec` gom:

- key,
- display name,
- factory function,
- optional dependency,
- kha nang feature importance.

Cac model ho tro:

| Model key | Model |
| --- | --- |
| `logistic_regression` | Spark Logistic Regression |
| `one_vs_rest_logistic` | Spark One-vs-Rest Logistic Regression |
| `decision_tree` | Spark Decision Tree |
| `random_forest` | Spark Random Forest |
| `multilayer_perceptron` | Spark Multilayer Perceptron |

Gia tri CV:

- Built a Spark MLlib model registry pattern to make ML experiments extensible and consistent.
- Supported multiple Spark classifiers with a common `features`, `label`, `prediction` contract.

### 8.8. `src/ai_model/utils.py`

Module utility cho ML:

- Xac dinh target `Health_Risk_Level`.
- Dinh nghia labels: Low Risk, Moderate Risk, High Risk.
- Loai bo cac cot khong nen dung lam feature, vi du id, date, hour, target, raw risk/anomaly flags.
- Doc Gold Parquet.
- Chuan bi dataframe cho train:
  - convert target sang numeric,
  - loai bo row thieu target,
  - chon feature numeric,
  - bo feature qua it non-null,
  - bo feature chi co mot gia tri,
  - fill missing bang median.
- Chia train/test:
  - neu co cot `date`, dung walk-forward time split,
  - neu khong, dung random stratified split.
- Doc/ghi JSON, JSONL cho model metadata.

Gia tri CV:

- Implemented reusable ML preprocessing utilities with numeric feature selection, median imputation and time-aware train/test splitting.

### 8.9. `src/ai_model/train_model.py`

Module train model:

- Doc du lieu Gold.
- Chuan bi features va target.
- Train mot model hoac tat ca model.
- Danh gia model bang:
  - accuracy,
  - macro precision,
  - macro recall,
  - macro F1,
  - weighted F1,
  - classification report,
  - confusion matrix.
- Trich xuat feature importance neu model ho tro.
- Luu artifact:
  - `spark_model/`,
  - `metrics.json`,
  - `classification_report.json`,
  - `confusion_matrix.csv`,
  - `feature_list.json`,
  - `feature_importance.csv`.
- Ghi model run vao `data/models/model_runs.jsonl`.
- Cap nhat `data/models/latest_model_summary.json`.
- Giu compatibility metrics summary cho Spark Random Forest:
  - `health_risk_rf_metrics.json`.

Gia tri CV:

- Built an ML training pipeline over curated Gold data with experiment metadata, model artifacts, evaluation reports and feature importance outputs.
- Implemented model run tracking and best-model summary generation without relying on an external ML platform.

### 8.10. `src/ai_model/compare_models.py`

Module compare model:

- Doc `model_runs.jsonl`.
- Tao `model_comparison.csv`.
- Tao `model_comparison_latest.csv`.
- Tao `model_comparison.json`.
- Cap nhat `latest_model_summary.json`.
- Sinh report Markdown `docs/report/model_comparison_summary.md`.
- So sanh model theo accuracy va macro F1.

Gia tri CV:

- Automated model comparison reporting across multiple algorithms using persisted experiment metadata.

### 8.11. `src/benchmark/run_benchmark.py`

Benchmark module ghi nhan latency snapshot dua tren artifact hien co:

- Dem file Parquet o Bronze, Silver, Gold.
- Tinh tong size file.
- Doc row count neu khong skip.
- Lay thoi gian file dau tien va file moi nhat.
- Query row count PostgreSQL neu database reachable.
- Tinh cac metric:
  - Kafka to Bronze seconds,
  - Bronze to Silver seconds,
  - Silver to Gold seconds,
  - Gold to PostgreSQL seconds,
  - Total latency seconds.
- Ghi ket qua vao `data/runs/benchmark_results.csv`.

Gia tri CV:

- Implemented a conservative benchmark snapshot tool that records latency evidence from data lake files and PostgreSQL serving output.

## 9. Chi tiet cac script van hanh

### 9.1. `scripts/1_reset_system.ps1`

Reset he thong demo:

- Xoa `data/bronze`, `data/silver`, `data/gold`, `data/checkpoints` trong container.
- Drop table PostgreSQL `gold_health_data`.
- Cai/kiem tra thu vien Python can thiet trong Jupyter container.
- Tai truoc package Spark Kafka connector.

### 9.2. `scripts/2_start_demo.ps1`

Khoi dong luong streaming:

- Mo Kafka Producer trong PowerShell rieng.
- Mo Spark ETL job trong PowerShell rieng.
- Chay serving layer theo vong lap moi 5 giay de dong bo Gold sang PostgreSQL.

### 9.3. `scripts/3_stop_system.ps1`

Dung he thong streaming:

- Dong cac cua so PowerShell co title Kafka Producer va Spark ETL Engine.
- Kill process Python va spark-submit trong container.

### 9.4. `scripts/4_run_benchmark.ps1`

Chay benchmark:

- Goi `src/benchmark/run_benchmark.py` trong Jupyter container.
- Ghi output vao `data/runs/benchmark_results.csv`.

### 9.5. `scripts/5_train_all_models.ps1`

Train tat ca model:

- Goi `train_model.py --model all`.
- Goi `compare_models.py`.
- Sinh artifacts trong `data/models`.

## 10. Data layers

### 10.1. Raw

Raw data nam o:

```text
data/raw/hourly_fitbit_sema_df_unprocessed.csv
```

Day la input goc cho pipeline.

### 10.2. Bronze

Bronze nam o:

```text
data/bronze
```

Dac diem:

- Du lieu gan raw nhat sau khi di qua Kafka va Spark.
- Luu bang Parquet.
- Phu hop cho audit va replay.

### 10.3. Silver

Silver nam o:

```text
data/silver
```

Dac diem:

- Da chuan hoa schema.
- Da drop cot khong can.
- Da xu ly missing values.
- Da chuyen doi don vi `sleep_duration`.
- Phu hop cho phan tich va feature engineering.

### 10.4. Gold

Gold nam o:

```text
data/gold
```

Dac diem:

- Co `activity_score`.
- Co `Health_Risk_Level`.
- Co anomaly level cho steps va bpm.
- La input cho dashboard, PostgreSQL serving va ML training.

## 11. Traceability va metadata

Project co nhieu thanh phan phuc vu traceability:

- `data/runs/current_run_id.txt`: run hien tai.
- `data/runs/RUN_*.json`: metadata cho pipeline run.
- `data/runs/<RUN_ID>/data_versions.json`: metadata version cua cac data layer neu duoc tao.
- `data/logs/pipeline_events.log`: event log cho cac hanh dong start, stop, train, benchmark.
- `data/models/model_runs.jsonl`: lich su train model.
- `data/models/latest_model_summary.json`: model moi nhat va best model.
- `data/runs/benchmark_results.csv`: lich su benchmark.

Diem noi bat:

- Co lien ket giua pipeline run va model run thong qua `pipeline_run_id`.
- Co event log de debug va trinh bay qua web.
- Co fallback khi run metadata chua day du, Streamlit van doc snapshot hien tai tu file system.

## 12. Machine Learning workflow

ML workflow cua project:

1. Pipeline tao Gold data.
2. ML module doc Gold Parquet.
3. Chuan bi feature numeric.
4. Loai bo cot khong nen dua vao model.
5. Xu ly missing bang median.
6. Chia train/test theo thoi gian neu co `date`.
7. Train mot hoac nhieu model.
8. Danh gia bang nhieu metric.
9. Luu model artifact va metrics.
10. Tao model comparison report.
11. Hien thi ket qua tren Streamlit.

Metric duoc ghi lai:

- Accuracy
- Macro Precision
- Macro Recall
- Macro F1
- Weighted F1
- Classification report
- Confusion matrix
- Feature importance
- Training time
- Train/test records
- Feature count

Diem hay de noi khi phong van:

- Project khong chi train mot model Random Forest co dinh, ma co registry cho nhieu model.
- Co nhieu model Spark MLlib de so sanh tren cung mot Gold dataset.
- Co walk-forward split theo thoi gian, phu hop hon voi du lieu time-series so voi random split thuan tuy.
- Co luu experiment metadata bang JSONL va CSV, giup reproducibility tot hon.

## 13. Benchmark workflow

Benchmark khong reset data va khong kill streaming job. No chi doc bang chung hien co:

- file count,
- row count,
- file size,
- first file time,
- latest file time,
- PostgreSQL row count,
- latency giua cac layer.

Diem nay giup benchmark an toan hon trong demo vi khong lam thay doi pipeline dang chay.

## 14. Cac diem ky thuat noi bat

Co the nhan manh trong CV:

- Xay dung pipeline Big Data end-to-end voi Kafka, Spark Structured Streaming, Parquet, PostgreSQL, Grafana va Streamlit.
- Ap dung Medallion Architecture de tach raw-like data, cleaned data va analytics-ready data.
- Thiet ke producer mo phong near real-time streaming tu historical CSV.
- Xu ly stream theo micro-batch bang `foreachBatch`.
- Lam sach schema va xu ly missing values theo user-level median.
- Sinh nhan risk mo phong va anomaly level cho du lieu suc khoe.
- Dong bo Gold layer sang PostgreSQL de phuc vu BI dashboard.
- Xay dung Streamlit portal de start/stop/reset pipeline, inspect data layers, train model va benchmark.
- Tich hop Airflow DAG de orchestration cac task pipeline.
- Xay dung ML training pipeline co model registry, artifact management va model comparison.
- Ghi run metadata, event log, model run metadata va benchmark results de ho tro traceability.
- Dockerize toan bo he thong de chay local reproducible.

## 15. Diem manh khi viet CV

### 15.1. Ban ngan gon 1 dong

Built an end-to-end Big Data healthcare streaming pipeline using Kafka, Spark Structured Streaming, Medallion Architecture, PostgreSQL, Grafana and Streamlit, with ML model comparison and benchmark tracking.

### 15.2. Ban 3 bullet cho CV

- Developed a near real-time healthcare data pipeline that streams Fitbit/SEMA records from CSV into Kafka, processes micro-batches with Spark Structured Streaming and stores curated data in Bronze, Silver and Gold Parquet layers.
- Built a serving and visualization layer using PostgreSQL, Grafana and Streamlit, enabling pipeline control, service diagnostics, Medallion data inspection, traceability logs and benchmark reporting.
- Implemented an ML experimentation workflow on Gold data with multiple classifiers, model registry, time-aware train/test split, metrics tracking, feature importance extraction and automated model comparison artifacts.

### 15.3. Ban chi tiet hon cho CV

- Designed and implemented an end-to-end Big Data healthcare demo platform for Fitbit/SEMA time-series data, simulating real-time ingestion with Kafka and processing events using Spark Structured Streaming.
- Applied Medallion Architecture by writing Bronze raw-like data, Silver cleaned data and Gold analytics-ready data in Parquet, including schema normalization, missing-value handling, simulated risk labeling and anomaly scoring.
- Built a PostgreSQL serving layer and Grafana dashboard integration to expose Gold data for BI visualization.
- Developed a Streamlit operations portal to start, stop and reset the pipeline, inspect data layers, monitor Docker services, view traceability metadata, run benchmark snapshots and trigger ML training.
- Implemented a Machine Learning workflow with Spark MLlib models, model registry, Spark model artifact storage, JSONL experiment tracking, classification metrics, confusion matrix, feature importance and automated model comparison.
- Containerized the platform with Docker Compose, including Kafka, Zookeeper, Spark, Jupyter, PostgreSQL, Grafana, Airflow and Streamlit services.

## 16. Project title va role goi y tren CV

### Option 1

**Big Data Healthcare Streaming Pipeline - Data Engineer / ML Engineer**

### Option 2

**End-to-End Fitbit Data Platform - Kafka, Spark, PostgreSQL, Grafana, Streamlit**

### Option 3

**Healthcare Data Lakehouse Demo with Streaming ETL and ML Model Comparison**

## 17. Tech stack de ghi vao CV

```text
Python, Pandas, PySpark, Apache Kafka, Spark Structured Streaming,
Apache Airflow, PostgreSQL, SQLAlchemy, Grafana, Streamlit, Plotly,
Docker, Docker Compose, Parquet, Spark MLlib, PowerShell
```

Neu CV can ngan gon:

```text
Python, Kafka, Spark Structured Streaming, Airflow, PostgreSQL, Grafana,
Streamlit, Docker, Parquet, Spark MLlib
```

## 18. Ket qua dau ra cua he thong

Project tao ra cac output:

| Output | Y nghia |
| --- | --- |
| `data/bronze` | Du lieu gan raw sau Kafka/Spark |
| `data/silver` | Du lieu da lam sach va chuan hoa |
| `data/gold` | Du lieu phan tich, risk label va anomaly level |
| `gold_health_data` | Bang PostgreSQL cho dashboard |
| `data/runs/RUN_*.json` | Metadata pipeline run |
| `data/logs/pipeline_events.log` | Event log cua cac hanh dong |
| `data/runs/benchmark_results.csv` | Ket qua benchmark latency |
| `data/models/model_runs.jsonl` | Lich su train model |
| `data/models/model_comparison.csv` | Bang so sanh model |
| `data/models/latest_model_summary.json` | Tom tat model tot nhat |
| `docs/report/model_comparison_summary.md` | Bao cao so sanh model |

## 19. Cach chay project

Khoi dong toan bo service:

```powershell
docker compose up -d
```

Mo web chinh:

```text
http://localhost:8501
```

Chay realtime demo:

```powershell
.\scripts\2_start_demo.ps1
```

Dung streaming:

```powershell
.\scripts\3_stop_system.ps1
```

Reset data demo:

```powershell
.\scripts\1_reset_system.ps1
```

Train tat ca model:

```powershell
.\scripts\5_train_all_models.ps1
```

Chay benchmark:

```powershell
.\scripts\4_run_benchmark.ps1
```

## 20. Cac URL demo

| Dich vu | URL |
| --- | --- |
| Streamlit | `http://localhost:8501` |
| Grafana | `http://localhost:3000` |
| Airflow | `http://localhost:8081` |
| Spark UI | `http://localhost:8080` |
| Jupyter | `http://localhost:8888` |

## 21. Gioi han cua project

Nhung diem can noi ro neu dua vao bao cao hoac phong van:

- He thong la demo local, chua phai production.
- `Health_Risk_Level` la nhan mo phong ky thuat, khong phai nhan y khoa that.
- Parquet hien tai khong co transaction log/time travel nhu Delta Lake.
- Traceability la metadata-based lineage, chua phai record-level lineage day du.
- Benchmark phu thuoc vao moi truong local va thoi diem chay.
- Security, authentication va deployment production chua phai trong scope chinh.

## 22. Cach giai thich project khi phong van

Co the trinh bay theo thu tu:

1. **Bai toan**: Du lieu wearable nhu Fitbit sinh lien tuc, can pipeline gan real-time de xu ly va phan tich.
2. **Ingestion**: Producer doc CSV lich su nhung phat lai theo thu tu thoi gian vao Kafka de mo phong stream.
3. **Processing**: Spark Structured Streaming doc Kafka va xu ly theo micro-batch.
4. **Data architecture**: Ap dung Bronze, Silver, Gold de tach raw data, cleaned data va analytics-ready data.
5. **Serving**: Gold data duoc push sang PostgreSQL de Grafana dashboard query nhanh.
6. **Operation portal**: Streamlit giup nguoi dung start/stop/reset pipeline, xem data layer, traceability, benchmark va ML.
7. **ML**: Train nhieu model tren Gold data, so sanh bang accuracy va macro F1, luu artifact va metrics.
8. **Traceability**: Moi lan chay co run_id, event log, benchmark result va model run metadata.
9. **Limitations**: Day la demo local, risk label la simulated, khong phai medical diagnosis.

## 23. Cau tra loi mau khi nha tuyen dung hoi

### Cau hoi: Project nay co gi khac voi mot dashboard don gian?

Project nay khong chi la dashboard. Dashboard chi la lop hien thi cuoi cung. Phia sau co Kafka de ingestion, Spark Structured Streaming de xu ly micro-batch, cac tang Bronze/Silver/Gold luu bang Parquet, PostgreSQL serving layer, Airflow orchestration, Streamlit operation portal, benchmark latency va ML model comparison. Vi vay no mo phong mot data platform end-to-end thay vi chi doc CSV va ve bieu do.

### Cau hoi: Vi sao dung Kafka?

Kafka duoc dung de mo phong luong event gan real-time. Producer phat tung record Fitbit theo thu tu ngay, gio va user vao topic `fitbit_hourly_raw`. Spark Structured Streaming doc topic nay de xu ly stream. Cach nay giong kien truc production hon so voi viec doc thang CSV bang batch job.

### Cau hoi: Vi sao dung Bronze/Silver/Gold?

Bronze giu du lieu gan raw de audit va replay. Silver chuan hoa schema, xu ly missing values va lam sach du lieu. Gold tao du lieu san sang cho dashboard va ML, bao gom `activity_score`, `Health_Risk_Level` va anomaly level. Cach chia nay giup pipeline de mo rong va de debug.

### Cau hoi: ML trong project co vai tro gi?

ML trong project dung de mo phong buoc downstream analytics tren Gold data. He thong train nhieu model Spark MLlib nhu Spark Logistic Regression, Spark One-vs-Rest Logistic Regression, Spark Decision Tree, Spark Random Forest va Spark Multilayer Perceptron, sau do luu metrics, confusion matrix, feature importance va so sanh model. Muc tieu la chung minh Gold layer co the phuc vu ML workflow, khong phai tao chan doan y khoa.

### Cau hoi: Traceability duoc lam nhu the nao?

Project ghi `run_id` cho tung lan chay, event log cho cac hanh dong, metadata data version neu co, benchmark results va model run metadata. Streamlit co trang Traceability de xem run summary, data versions, model runs va events. Đây la metadata-based lineage.

## 24. Phien ban mo ta cuc ngan cho LinkedIn

Built a Dockerized Big Data Healthcare demo platform that simulates near real-time Fitbit streaming with Kafka, processes data using Spark Structured Streaming, organizes outputs into Bronze/Silver/Gold Parquet layers, serves Gold data to PostgreSQL/Grafana, and provides a Streamlit portal for pipeline operations, traceability, benchmarking and ML model comparison.

## 25. Phien ban tieng Viet cho CV

Xay dung he thong Big Data Healthcare gan thoi gian thuc cho du lieu Fitbit/SEMA, su dung Kafka de streaming ingestion, Spark Structured Streaming de xu ly micro-batch, luu tru du lieu theo kien truc Medallion Bronze/Silver/Gold bang Parquet, dong bo tang Gold sang PostgreSQL de truc quan hoa tren Grafana, va phat trien cong Streamlit de dieu khien pipeline, theo doi traceability, chay benchmark latency va huan luyen/so sanh nhieu mo hinh Machine Learning.

## 26. Tu khoa nen dua vao CV

- Big Data
- Data Engineering
- Streaming Pipeline
- Kafka
- Spark Structured Streaming
- PySpark
- Medallion Architecture
- Data Lakehouse
- Parquet
- PostgreSQL
- Grafana
- Streamlit
- Airflow
- Docker Compose
- Machine Learning Pipeline
- Model Registry
- Model Comparison
- Traceability
- Benchmarking
- Time-series Healthcare Data
