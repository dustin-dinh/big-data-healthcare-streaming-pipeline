# TÃ³m táº¯t há»‡ thá»‘ng Big Data Healthcare Pipeline

## 1. ThÃ´ng tin chung

- TÃªn há»‡ thá»‘ng: Big Data Healthcare Pipeline
- Miá»n bÃ i toÃ¡n: dá»¯ liá»‡u sá»©c khá»e tá»« thiáº¿t bá»‹ Ä‘eo Fitbit/SEMA
- Kiá»ƒu há»‡ thá»‘ng: pipeline Big Data gáº§n thá»i gian thá»±c, cÃ³ trá»±c quan hÃ³a vÃ  Machine Learning
- CÃ´ng nghá»‡ chÃ­nh: Docker Compose, Kafka, Spark Structured Streaming, PostgreSQL, Grafana, Airflow, Streamlit, Spark MLlib
- Dá»¯ liá»‡u Ä‘áº§u vÃ o: `data/raw/hourly_fitbit_sema_df_unprocessed.csv`
- Äáº§u ra chÃ­nh: dá»¯ liá»‡u Bronze/Silver/Gold, báº£ng PostgreSQL `gold_health_data`, dashboard Grafana, model Random Forest

Má»¥c tiÃªu cá»§a há»‡ thá»‘ng lÃ  mÃ´ phá»ng má»™t quy trÃ¬nh thu tháº­p, xá»­ lÃ½, phá»¥c vá»¥ vÃ  phÃ¢n tÃ­ch dá»¯ liá»‡u sá»©c khá»e theo luá»“ng. Tá»« file CSV ban Ä‘áº§u, dá»¯ liá»‡u Ä‘Æ°á»£c Ä‘Æ°a vÃ o Kafka, xá»­ lÃ½ báº±ng Spark Streaming, lÆ°u trá»¯ theo mÃ´ hÃ¬nh Medallion Lakehouse, Ä‘áº©y sang PostgreSQL Ä‘á»ƒ trá»±c quan hÃ³a báº±ng Grafana, Ä‘á»“ng thá»i dÃ¹ng táº§ng Gold Ä‘á»ƒ huáº¥n luyá»‡n mÃ´ hÃ¬nh phÃ¢n loáº¡i má»©c rá»§i ro sá»©c khá»e mÃ´ phá»ng.

## 2. BÃ i toÃ¡n nghiÃªn cá»©u

### 2.1. Váº¥n Ä‘á» Ä‘áº·t ra

Dá»¯ liá»‡u tá»« thiáº¿t bá»‹ Ä‘eo thÆ°á»ng cÃ³ cÃ¡c Ä‘áº·c Ä‘iá»ƒm:

- ÄÆ°á»£c ghi nháº­n liÃªn tá»¥c theo thá»i gian.
- CÃ³ nhiá»u loáº¡i tÃ­n hiá»‡u nhÆ° bÆ°á»›c chÃ¢n, calories, quÃ£ng Ä‘Æ°á»ng, nhá»‹p tim, BMI, cáº£m xÃºc vÃ  ngá»¯ cáº£nh hoáº¡t Ä‘á»™ng.
- Cáº§n xá»­ lÃ½ theo luá»“ng Ä‘á»ƒ cÃ³ thá»ƒ theo dÃµi gáº§n thá»i gian thá»±c.
- Cáº§n lÃ m sáº¡ch trÆ°á»›c khi dÃ¹ng cho dashboard hoáº·c mÃ´ hÃ¬nh há»c mÃ¡y.

CÃ¢u há»i chÃ­nh cá»§a Ä‘á»“ Ã¡n:

> Tá»« dá»¯ liá»‡u Fitbit/SEMA thÃ´, cÃ³ thá»ƒ xÃ¢y dá»±ng má»™t pipeline Big Data local Ä‘á»ƒ thu tháº­p, lÃ m sáº¡ch, tá»•ng há»£p, trá»±c quan hÃ³a vÃ  huáº¥n luyá»‡n mÃ´ hÃ¬nh ML minh há»a hay khÃ´ng?

### 2.2. Má»¥c tiÃªu cá»¥ thá»ƒ

- MÃ´ phá»ng ingestion dá»¯ liá»‡u sá»©c khá»e vÃ o Kafka.
- Xá»­ lÃ½ dá»¯ liá»‡u báº±ng Spark Structured Streaming theo micro-batch.
- Tá»• chá»©c dá»¯ liá»‡u thÃ nh 3 táº§ng Medallion: Bronze, Silver, Gold.
- LÃ m sáº¡ch schema, xá»­ lÃ½ giÃ¡ trá»‹ thiáº¿u vÃ  táº¡o feature phÃ¢n tÃ­ch.
- Táº¡o nhÃ£n `Health_Risk_Level` Ä‘á»ƒ minh há»a phÃ¢n loáº¡i rá»§i ro dá»±a trÃªn hoáº¡t Ä‘á»™ng.
- ÄÆ°a dá»¯ liá»‡u Gold sang PostgreSQL lÃ m serving layer.
- Trá»±c quan hÃ³a dá»¯ liá»‡u báº±ng Grafana vÃ  Streamlit.
- Huáº¥n luyá»‡n Random Forest trÃªn dá»¯ liá»‡u Gold vÃ  lÆ°u model/metrics.
- Há»— trá»£ váº­n hÃ nh báº±ng Airflow DAG vÃ  script PowerShell.

## 3. Dá»¯ liá»‡u Ä‘áº§u vÃ o

File dá»¯ liá»‡u gá»‘c:

```text
data/raw/hourly_fitbit_sema_df_unprocessed.csv
```

Thá»‘ng kÃª hiá»‡n táº¡i trong workspace:

| Thuá»™c tÃ­nh | GiÃ¡ trá»‹ |
| --- | ---: |
| Sá»‘ dÃ²ng dá»¯ liá»‡u | 159,508 |
| Sá»‘ ngÆ°á»i dÃ¹ng duy nháº¥t | 71 |
| Sá»‘ cá»™t | 39 |
| Dung lÆ°á»£ng file | 21,137,596 bytes, khoáº£ng 21.1 MB |
| Khoáº£ng thá»i gian | 2021-04-08 Ä‘áº¿n 2022-01-22 |

CÃ¡c nhÃ³m cá»™t chÃ­nh:

| NhÃ³m cá»™t | VÃ­ dá»¥ | Ã nghÄ©a |
| --- | --- | --- |
| Äá»‹nh danh vÃ  thá»i gian | `id`, `date`, `hour` | XÃ¡c Ä‘á»‹nh ngÆ°á»i dÃ¹ng vÃ  má»‘c thá»i gian theo giá» |
| Hoáº¡t Ä‘á»™ng | `steps`, `calories`, `distance`, `activityType` | Pháº£n Ã¡nh má»©c Ä‘á»™ váº­n Ä‘á»™ng |
| Sinh hiá»‡u | `bpm`, `temperature` | TÃ­n hiá»‡u theo dÃµi tráº¡ng thÃ¡i cÆ¡ thá»ƒ |
| Má»¥c tiÃªu vÃ  vÃ¹ng nhá»‹p tim | `step_goal`, `minutes_in_default_zone_1` | Má»¥c tiÃªu váº­n Ä‘á»™ng vÃ  vÃ¹ng nhá»‹p tim |
| NhÃ¢n kháº©u há»c | `age`, `gender`, `bmi` | ThÃ´ng tin ná»n cá»§a ngÆ°á»i dÃ¹ng |
| Cáº£m xÃºc | `ALERT`, `HAPPY`, `SAD`, `TENSE/ANXIOUS` | Tráº¡ng thÃ¡i cáº£m xÃºc tá»« SEMA |
| Ngá»¯ cáº£nh | `GYM`, `HOME`, `WORK/SCHOOL`, `OUTDOORS` | Bá»‘i cáº£nh sinh hoáº¡t hoáº·c hoáº¡t Ä‘á»™ng |

Producer chá»‰ lá»c má»™t nhÃ³m `TOP_7_USERS` trong `src/config.py` Ä‘á»ƒ demo gá»n hÆ¡n, thay vÃ¬ stream toÃ n bá»™ 159,508 báº£n ghi.

## 4. Kiáº¿n trÃºc tá»•ng thá»ƒ

```text
Raw CSV Fitbit/SEMA
        |
        v
Kafka Producer - src/ingestion/kafka_producer.py
        |
        v
Kafka topic - fitbit_hourly_raw
        |
        v
Spark Structured Streaming - src/processing/spark_etl.py
        |
        +--> Bronze Parquet - data/bronze
        |
        +--> Silver Parquet - data/silver
        |
        +--> Gold Parquet - data/gold
                    |
                    +--> PostgreSQL - gold_health_data
                    |          |
                    |          +--> Grafana dashboard
                    |
                    +--> Random Forest model
                               |
                               +--> random_forest/<model_run_id>/spark_model
                               +--> health_risk_rf_metrics.json

Airflow DAG, Streamlit portal vÃ  PowerShell scripts há»— trá»£ Ä‘iá»u phá»‘i, demo vÃ  váº­n hÃ nh.
```

## 5. Stack cÃ´ng nghá»‡

| NhÃ³m | CÃ´ng nghá»‡ | Vai trÃ² |
| --- | --- | --- |
| Container | Docker, Docker Compose | ÄÃ³ng gÃ³i vÃ  khá»Ÿi Ä‘á»™ng toÃ n bá»™ há»‡ sinh thÃ¡i local |
| Message broker | Kafka, Zookeeper | Nháº­n vÃ  phÃ¡t dá»¯ liá»‡u streaming |
| Xá»­ lÃ½ Big Data | Apache Spark 3.5.1, Structured Streaming | Äá»c Kafka, xá»­ lÃ½ micro-batch, ghi Parquet |
| Data lake | Local folder `/data`, Parquet | LÆ°u Bronze, Silver, Gold vÃ  checkpoint |
| Serving | PostgreSQL 13 | LÆ°u báº£ng `gold_health_data` phá»¥c vá»¥ dashboard |
| Visualization | Grafana | Trá»±c quan hÃ³a activity, BPM vÃ  risk level |
| Web portal | Streamlit | Cá»•ng demo Ä‘á»ƒ xem dá»¯ liá»‡u, start/stop/reset, train model |
| Orchestration | Apache Airflow 2.7.1 | Äiá»u phá»‘i producer vÃ  Spark ETL |
| Machine Learning | Spark MLlib, Spark ML persistence | Train vÃ  lÆ°u Random Forest |
| Váº­n hÃ nh | PowerShell scripts | Reset, start demo, stop demo |

## 6. Cáº¥u trÃºc thÆ° má»¥c

```text
DLL/
|-- README.md
|-- MO_WEB_NHANH.md
|-- docker-compose.yml
|-- Dockerfile.streamlit
|-- requirements.txt
|-- streamlit_app.py
|-- dags/
|   `-- fitbit_pipeline_dag.py
|-- data/
|   |-- raw/
|   |-- bronze/
|   |-- silver/
|   |-- gold/
|   |-- checkpoints/
|   |-- models/
|   |-- runs/
|   `-- logs/
|-- docs/
|   |-- technical/
|   |-- report/
|   `-- references/
|-- scripts/
|-- src/
|   |-- config.py
|   |-- ingestion/
|   |-- processing/
|   `-- ai_model/
`-- tools/
```

Vai trÃ² chÃ­nh:

- `src/`: mÃ£ nguá»“n ingestion, processing, serving vÃ  ML.
- `dags/`: Airflow DAG Ä‘iá»u phá»‘i pipeline.
- `data/`: dá»¯ liá»‡u raw, output pipeline, checkpoint, model, log vÃ  metadata run.
- `docs/`: tÃ i liá»‡u ká»¹ thuáº­t, bÃ¡o cÃ¡o vÃ  tÃ i liá»‡u tham kháº£o.
- `scripts/`: script PowerShell Ä‘á»ƒ váº­n hÃ nh demo.
- `streamlit_app.py`: cá»•ng web demo vÃ  Ä‘iá»u khiá»ƒn pipeline.
- `docker-compose.yml`: khai bÃ¡o cÃ¡c service cháº¡y local.

## 7. CÃ¡c thÃ nh pháº§n Ä‘Ã£ xÃ¢y dá»±ng

### 7.1. Cáº¥u hÃ¬nh há»‡ thá»‘ng - `src/config.py`

File nÃ y Ä‘á»‹nh nghÄ©a:

- `DATA_DIR`: tá»± chá»n `/data` khi cháº¡y trong Docker hoáº·c `data/` khi cháº¡y local.
- ÄÆ°á»ng dáº«n CSV raw.
- Kafka bootstrap server: `dll-kafka:9092`.
- Kafka topic: `fitbit_hourly_raw`.
- Danh sÃ¡ch 7 user dÃ¹ng cho demo streaming.

Ã nghÄ©a: gom cáº¥u hÃ¬nh chung Ä‘á»ƒ cÃ¡c module sá»­ dá»¥ng thá»‘ng nháº¥t.

### 7.2. Ingestion - `src/ingestion/kafka_producer.py`

Chá»©c nÄƒng:

- Äá»c CSV raw báº±ng Pandas.
- Lá»c dá»¯ liá»‡u theo `TOP_7_USERS`.
- Sáº¯p xáº¿p dá»¯ liá»‡u theo `date`, `hour`, thá»© tá»± user.
- Chuyá»ƒn tá»«ng dÃ²ng thÃ nh JSON.
- Gá»­i message vÃ o Kafka topic `fitbit_hourly_raw`.
- CÃ³ delay theo tá»«ng record vÃ  theo tá»«ng giá» giáº£ láº­p.

Káº¿t quáº£ Ä‘Ã£ lÃ m Ä‘Æ°á»£c:

- Biáº¿n file CSV tÄ©nh thÃ nh luá»“ng dá»¯ liá»‡u streaming.
- MÃ´ phá»ng thiáº¿t bá»‹ hoáº·c sensor gá»­i dá»¯ liá»‡u gáº§n thá»i gian thá»±c.
- Xá»­ lÃ½ giÃ¡ trá»‹ thiáº¿u Ä‘á»ƒ JSON gá»­i vÃ o Kafka khÃ´ng chá»©a NaN.

### 7.3. Xá»­ lÃ½ Medallion - `src/processing/spark_etl.py`

ÄÃ¢y lÃ  module trung tÃ¢m cá»§a pipeline.

Chá»©c nÄƒng:

- Khá»Ÿi táº¡o Spark session `HealthCare_Medallion_Streaming`.
- Äá»c stream tá»« Kafka.
- Láº¥y schema tá»« CSV raw báº±ng Spark infer schema.
- Parse Kafka value JSON thÃ nh dataframe.
- Xá»­ lÃ½ tá»«ng micro-batch báº±ng `foreachBatch`.
- Ghi 3 táº§ng Bronze, Silver, Gold.

#### Táº§ng Bronze

Má»¥c Ä‘Ã­ch:

- LÆ°u dá»¯ liá»‡u Ä‘Ã£ parse tá»« Kafka gáº§n nhÆ° nguyÃªn báº£n.
- Phá»¥c vá»¥ audit, replay vÃ  Ä‘á»‘i chiáº¿u vá»›i raw.

Káº¿t quáº£:

- Dá»¯ liá»‡u Ä‘Æ°á»£c ghi append vÃ o `data/bronze` dÆ°á»›i dáº¡ng Parquet.

#### Táº§ng Silver

Má»¥c Ä‘Ã­ch:

- LÃ m sáº¡ch vÃ  chuáº©n hÃ³a dá»¯ liá»‡u.

CÃ¡c xá»­ lÃ½ chÃ­nh:

- Chuáº©n hÃ³a tÃªn cá»™t:
  - `bmi` -> `BMI`
  - `TENSE/ANXIOUS` -> `TENSE_ANXIOUS`
  - `RESTED/RELAXED` -> `RESTED_RELAXED`
  - `WORK/SCHOOL` -> `WORK_SCHOOL`
- Loáº¡i bá» cá»™t index thá»«a: `H1`, `_c0`, `Unnamed: 0`.
- Loáº¡i bá» má»™t sá»‘ cá»™t Ã­t cáº§n cho demo hoáº·c thiáº¿u nhiá»u: `spo2`, `stress_score`, `badgeType`, `scl_avg`, `step_goal`, `min_goal`, `max_goal`.
- Chuáº©n hÃ³a `BMI`, vÃ­ dá»¥ `<19` thÃ nh `18.9`.
- Chuyá»ƒn `sleep_duration` tá»« milliseconds sang minutes náº¿u cá»™t tá»“n táº¡i.
- Fill null cho nhÃ³m hoáº¡t Ä‘á»™ng: `steps`, `calories`, `distance`, `active_minutes`.
- Impute median theo user cho `bpm`, `resting_hr`, `sleep_duration` náº¿u cÃ¡c cá»™t nÃ y tá»“n táº¡i.

Káº¿t quáº£:

- Dá»¯ liá»‡u sau lÃ m sáº¡ch Ä‘Æ°á»£c ghi append vÃ o `data/silver`.

#### Táº§ng Gold

Má»¥c Ä‘Ã­ch:

- Táº¡o feature phá»¥c vá»¥ dashboard vÃ  ML.
- Táº¡o nhÃ£n mÃ´ phá»ng Ä‘á»ƒ demo classification.

CÃ¡c xá»­ lÃ½ chÃ­nh:

- Táº¡o `activity_score = steps + calories`.
- Táº¡o `Health_Risk_Level` báº±ng cÃ¡ch chia dá»¯ liá»‡u thÃ nh 3 nhÃ³m theo `activity_score` giáº£m dáº§n:
  - `0`: Low Risk
  - `1`: Moderate Risk
  - `2`: High Risk
- Táº¡o má»©c báº¥t thÆ°á»ng theo user:
  - `steps_anomaly_level`
  - `bpm_anomaly_level`
- CÃ¡c má»©c anomaly gá»“m: `normal`, `green_minor`, `yellow_moderate`, `red_critical`.

Káº¿t quáº£:

- Dá»¯ liá»‡u Gold Ä‘Æ°á»£c ghi vÃ o `data/gold`, lÃ m Ä‘áº§u vÃ o cho PostgreSQL, Grafana vÃ  Random Forest.

### 7.4. Serving layer - `src/processing/serving_layer.py`

Chá»©c nÄƒng:

- Äá»c toÃ n bá»™ Parquet trong `/data/gold`.
- Káº¿t ná»‘i PostgreSQL báº±ng SQLAlchemy.
- Ghi dá»¯ liá»‡u vÃ o báº£ng `gold_health_data`.
- Äá»c metadata run trong `/data/runs` vÃ  ghi vÃ o báº£ng `pipeline_runs` náº¿u cÃ³.

Káº¿t quáº£:

- Táº¡o táº§ng phá»¥c vá»¥ dashboard.
- Grafana cÃ³ thá»ƒ query trá»±c tiáº¿p tá»« PostgreSQL thay vÃ¬ Ä‘á»c Parquet.

LÆ°u Ã½:

- Hiá»‡n Ä‘ang dÃ¹ng `if_exists="replace"`, nghÄ©a lÃ  má»—i láº§n cháº¡y sáº½ thay tháº¿ toÃ n bá»™ báº£ng. CÃ¡ch nÃ y phÃ¹ há»£p demo, nhÆ°ng vá»›i production nÃªn chuyá»ƒn sang incremental upsert.

### 7.5. Machine Learning - `src/ai_model/train_model.py`

Chá»©c nÄƒng:

- Äá»c dá»¯ liá»‡u Gold báº±ng Pandas.
- Kiá»ƒm tra target `Health_Risk_Level`.
- Chá»n cÃ¡c feature cÃ³ tá»“n táº¡i trong dataframe.
- KhÃ´ng dÃ¹ng `steps`, `calories`, `activity_score` Ä‘á»ƒ giáº£m leakage vÃ¬ target Ä‘Æ°á»£c táº¡o tá»« `activity_score`.
- TÃ¡ch train/test theo thá»i gian náº¿u cÃ³ cá»™t `date`, gá»i lÃ  `walk_forward_time_split`.
- Train `Spark RandomForestClassifier`.
- ÄÃ¡nh giÃ¡ báº±ng accuracy, classification report vÃ  feature importance.
- LÆ°u model vÃ o `data/models/random_forest/<model_run_id>/spark_model`.
- LÆ°u metrics vÃ o `data/models/health_risk_rf_metrics.json`.

Metrics hiá»‡n táº¡i:

| Thuá»™c tÃ­nh | GiÃ¡ trá»‹ |
| --- | ---: |
| Model | Spark RandomForestClassifier |
| Thá»i Ä‘iá»ƒm táº¡o metrics | 2026-05-28 13:48:21 |
| Sá»‘ record Gold dÃ¹ng train/evaluate | 3,036 |
| Train records | 2,428 |
| Test records | 608 |
| Chiáº¿n lÆ°á»£c split | walk_forward_time_split |
| Accuracy | 58.72% |
| Features | `bpm`, `distance`, `HAPPY`, `SAD`, `ALERT` |

Feature importance hiá»‡n táº¡i:

| Feature | Importance |
| --- | ---: |
| `distance` | 57.87% |
| `bpm` | 41.47% |
| `HAPPY` | 0.35% |
| `SAD` | 0.20% |
| `ALERT` | 0.11% |

Diá»…n giáº£i Ä‘Ãºng:

- MÃ´ hÃ¬nh cÃ³ giÃ¡ trá»‹ minh há»a ML trÃªn táº§ng Gold.
- `Health_Risk_Level` lÃ  nhÃ£n mÃ´ phá»ng dá»±a trÃªn hoáº¡t Ä‘á»™ng, khÃ´ng pháº£i nhÃ£n y khoa tháº­t.
- Káº¿t quáº£ khÃ´ng Ä‘Æ°á»£c diá»…n giáº£i nhÆ° cháº©n Ä‘oÃ¡n bá»‡nh hoáº·c tÆ° váº¥n sá»©c khá»e.

### 7.6. Orchestration - `dags/fitbit_pipeline_dag.py`

DAG Airflow:

- TÃªn DAG: `fitbit_medallion_pipeline`
- Lá»‹ch cháº¡y: háº±ng ngÃ y
- `catchup=False`

CÃ¡c task:

- `check_source_data`: kiá»ƒm tra CSV raw tá»“n táº¡i trong container Jupyter.
- `run_kafka_producer`: cháº¡y producer trong container Jupyter.
- `run_spark_etl`: cháº¡y Spark ETL trong container Spark master.

Dependency:

```text
check_source_data >> [run_kafka_producer, run_spark_etl]
```

Káº¿t quáº£:

- CÃ³ kháº£ nÄƒng Ä‘iá»u phá»‘i luá»“ng end-to-end báº±ng Airflow.
- PhÃ¹ há»£p demo workflow, nhÆ°ng cÃ¡c task streaming cháº¡y background nÃªn Airflow chÆ°a theo dÃµi sÃ¢u tráº¡ng thÃ¡i process sau khi khá»Ÿi Ä‘á»™ng.

### 7.7. Web portal - `streamlit_app.py`

Streamlit portal Ä‘Ã³ng vai trÃ² lá»›p trÃ¬nh bÃ y vÃ  váº­n hÃ nh.

Chá»©c nÄƒng chÃ­nh:

- Hiá»ƒn thá»‹ thÃ´ng tin dataset raw vÃ  táº§ng Gold.
- Hiá»ƒn thá»‹ sá»‘ file Parquet cá»§a Bronze, Silver, Gold.
- Start pipeline, stop pipeline, reset dá»¯ liá»‡u.
- Xem log producer, Spark, serving.
- Kiá»ƒm tra tráº¡ng thÃ¡i Kafka, Spark, PostgreSQL, Grafana vÃ  cÃ¡c táº§ng dá»¯ liá»‡u.
- NhÃºng Grafana dashboard báº±ng iframe.
- Train Random Forest tá»« giao diá»‡n.
- Hiá»ƒn thá»‹ metrics model, classification report vÃ  feature importance.
- Ghi event log vÃ  metadata run.

Káº¿t quáº£:

- Há»‡ thá»‘ng cÃ³ cá»•ng demo táº­p trung, khÃ´ng chá»‰ cÃ³ code backend.
- NgÆ°á»i dÃ¹ng cÃ³ thá»ƒ truy cáº­p `http://localhost:8501` Ä‘á»ƒ xem web chÃ­nh.

### 7.8. Script váº­n hÃ nh

| Script | Vai trÃ² |
| --- | --- |
| `scripts/initialize_data_folders.ps1` | Táº¡o cÃ¡c thÆ° má»¥c `data/raw`, `data/bronze`, `data/silver`, `data/gold` |
| `scripts/1_reset_system.ps1` | XÃ³a Bronze/Silver/Gold/checkpoints, drop báº£ng PostgreSQL, cÃ i thÆ° viá»‡n cáº§n thiáº¿t |
| `scripts/2_start_demo.ps1` | Khá»Ÿi Ä‘á»™ng Kafka Producer, Spark ETL vÃ  loop serving layer |
| `scripts/3_stop_system.ps1` | Dá»«ng producer, Spark ETL vÃ  cÃ¡c process liÃªn quan |

## 8. Docker Compose vÃ  cÃ¡c dá»‹ch vá»¥

| Service | Port | Vai trÃ² |
| --- | --- | --- |
| `zookeeper` | 2181 | Metadata cho Kafka |
| `kafka` | 9092, 29092 | Message broker cho topic `fitbit_hourly_raw` |
| `spark-master` | 8080, 7077 | Spark master vÃ  Spark UI |
| `spark-worker` | - | Worker xá»­ lÃ½ Spark |
| `jupyter` | 8888 | MÃ´i trÆ°á»ng Python/PySpark, cháº¡y producer vÃ  serving |
| `dll-postgres` | 5432 | Database serving |
| `dll-grafana` | 3000 | Dashboard |
| `dll-airflow` | 8081 | Airflow standalone |
| `dll-streamlit` | 8501 | Web portal chÃ­nh |

CÃ¡c URL quan trá»ng:

| Dá»‹ch vá»¥ | URL |
| --- | --- |
| Streamlit | `http://localhost:8501` |
| Grafana | `http://localhost:3000` |
| Airflow | `http://localhost:8081` |
| Spark UI | `http://localhost:8080` |
| Jupyter | `http://localhost:8888` |

## 9. Káº¿t quáº£ Ä‘Ã£ Ä‘áº¡t Ä‘Æ°á»£c trong workspace

### 9.1. Artifact dá»¯ liá»‡u

Thá»‘ng kÃª file Parquet hiá»‡n táº¡i:

| Táº§ng | Sá»‘ file Parquet | Tá»•ng dung lÆ°á»£ng gáº§n Ä‘Ãºng |
| --- | ---: | ---: |
| Bronze | 460 | 4.37 MB |
| Silver | 1,092 | 8.04 MB |
| Gold | 156 | 1.69 MB |

Ã nghÄ©a:

- Pipeline Ä‘Ã£ sinh dá»¯ liá»‡u á»Ÿ cáº£ 3 táº§ng Medallion.
- ÄÃ£ cÃ³ dá»¯ liá»‡u Gold Ä‘á»ƒ phá»¥c vá»¥ dashboard vÃ  train model.
- Checkpoint Spark náº±m trong `data/checkpoints`, há»— trá»£ streaming tiáº¿p tá»¥c tá»« offset Ä‘Ã£ xá»­ lÃ½.

### 9.2. Artifact model

| File | Vai trÃ² | Dung lÆ°á»£ng |
| --- | --- | ---: |
| `data/models/random_forest/<model_run_id>/spark_model` | Model Random Forest Ä‘Ã£ train | 16,879,009 bytes |
| `data/models/health_risk_rf_metrics.json` | Metrics Ä‘Ã¡nh giÃ¡ model | 2,027 bytes |

### 9.3. Metadata run vÃ  log

Hiá»‡n cÃ³:

- 27 file metadata run trong `data/runs`.
- File log sá»± kiá»‡n: `data/logs/pipeline_events.log`.
- Run gáº§n Ä‘Ã¢y Ä‘Æ°á»£c ghi nháº­n: `RUN_20260530_074333`.
- Tráº¡ng thÃ¡i run gáº§n Ä‘Ã¢y: `STOPPED`.
- Thá»i gian run gáº§n Ä‘Ã¢y: báº¯t Ä‘áº§u `2026-05-30 07:43:33`, káº¿t thÃºc `2026-05-30 07:59:36`.

Log ghi nháº­n cÃ¡c sá»± kiá»‡n nhÆ° reset dá»¯ liá»‡u, start demo, stop demo vÃ  train model.

## 10. Tá»« thÃ nh pháº§n nÃ o táº¡o ra káº¿t quáº£ nÃ o

| Äáº§u vÃ o hoáº·c thÃ nh pháº§n | Xá»­ lÃ½ | Äáº§u ra |
| --- | --- | --- |
| CSV Fitbit/SEMA | Producer lá»c user, sáº¯p xáº¿p theo thá»i gian, serialize JSON | Message Kafka |
| Kafka topic | Spark Ä‘á»c stream, parse JSON theo schema CSV | DataFrame micro-batch |
| Spark Bronze | LÆ°u dá»¯ liá»‡u gáº§n raw | `data/bronze` |
| Spark Silver | LÃ m sáº¡ch schema, drop cá»™t thá»«a, fill null, chuáº©n hÃ³a BMI | `data/silver` |
| Spark Gold | Táº¡o `activity_score`, `Health_Risk_Level`, anomaly level | `data/gold` |
| Gold Parquet | Serving layer Ä‘á»c vÃ  ghi PostgreSQL | `gold_health_data` |
| PostgreSQL | Grafana query dashboard | Biá»ƒu Ä‘á»“ trá»±c quan |
| Gold Parquet | Random Forest train/evaluate | `.pkl` model vÃ  `.json` metrics |
| Streamlit | Tá»•ng há»£p Ä‘iá»u khiá»ƒn, log, dashboard, ML | Cá»•ng demo táº­p trung |
| Airflow/scripts | Äiá»u phá»‘i vÃ  váº­n hÃ nh | Pipeline cÃ³ thá»ƒ start/stop/reset |

## 11. Äiá»ƒm máº¡nh cá»§a há»‡ thá»‘ng

- Kiáº¿n trÃºc rÃµ rÃ ng theo luá»“ng Big Data: ingestion, processing, storage, serving, analytics, ML.
- CÃ³ mÃ´ hÃ¬nh Medallion Ä‘á»ƒ phÃ¢n táº§ng dá»¯ liá»‡u.
- Cháº¡y Ä‘Æ°á»£c local báº±ng Docker Compose, thuáº­n tiá»‡n cho Ä‘á»“ Ã¡n vÃ  demo.
- CÃ³ cáº£ backend pipeline vÃ  frontend demo.
- CÃ³ dashboard Grafana vÃ  Streamlit Ä‘á»ƒ trÃ¬nh bÃ y trá»±c quan.
- CÃ³ model Random Forest vÃ  metrics lÆ°u thÃ nh artifact.
- CÃ³ metadata run vÃ  event log Ä‘á»ƒ truy váº¿t quÃ¡ trÃ¬nh demo.
- CÃ³ script reset/start/stop giÃºp váº­n hÃ nh láº·p láº¡i.

## 12. Háº¡n cháº¿ cáº§n nÃªu rÃµ trong bÃ¡o cÃ¡o

- `Health_Risk_Level` lÃ  nhÃ£n mÃ´ phá»ng, Ä‘Æ°á»£c táº¡o tá»« `activity_score`, khÃ´ng pháº£i ground truth y khoa.
- Model ML chÆ°a pháº£i cÃ´ng cá»¥ dá»± Ä‘oÃ¡n bá»‡nh tháº­t, khÃ´ng Ä‘Æ°á»£c dÃ¹ng nhÆ° cháº©n Ä‘oÃ¡n hoáº·c tÆ° váº¥n y táº¿.
- Serving layer Ä‘ang replace toÃ n bá»™ báº£ng PostgreSQL má»—i láº§n cháº¡y, phÃ¹ há»£p demo nhÆ°ng chÆ°a tá»‘i Æ°u production.
- Airflow task cháº¡y producer vÃ  Spark báº±ng `docker exec -d`, nÃªn Airflow khÃ³ theo dÃµi tráº¡ng thÃ¡i process sau khi Ä‘Ã£ khá»Ÿi Ä‘á»™ng.
- Dá»¯ liá»‡u demo Ä‘Æ°á»£c lá»c vá» 7 user, nÃªn chÆ°a Ä‘áº¡i diá»‡n cho toÃ n bá»™ 71 user.
- Há»‡ thá»‘ng Ä‘ang dÃ¹ng Parquet thuáº§n, chÆ°a cÃ³ transaction log nhÆ° Delta Lake hoáº·c Iceberg.
- Má»™t sá»‘ tÃ i liá»‡u/comment cÅ© trong repo cÃ³ hiá»‡n tÆ°á»£ng lá»—i dáº¥u tiáº¿ng Viá»‡t khi Ä‘á»c báº±ng terminal, cáº§n chuáº©n hÃ³a encoding náº¿u Ä‘Æ°a vÃ o bÃ¡o cÃ¡o chÃ­nh thá»©c.

## 13. HÆ°á»›ng phÃ¡t triá»ƒn tiáº¿p theo

- Chuáº©n hÃ³a schema raw báº±ng file schema riÃªng thay vÃ¬ infer schema má»—i láº§n.
- TÃ¡ch pipeline thÃ nh cÃ¡c job riÃªng: Kafka to Bronze, Bronze to Silver, Silver to Gold.
- DÃ¹ng Delta Lake hoáº·c Iceberg Ä‘á»ƒ cÃ³ transaction, schema evolution vÃ  upsert.
- Cáº£i tiáº¿n serving layer theo hÆ°á»›ng incremental upsert vÃ o PostgreSQL.
- Táº¡o dashboard Grafana máº«u Ä‘áº§y Ä‘á»§ hÆ¡n: tá»•ng user, tá»•ng record, phÃ¢n bá»‘ risk, BPM trend, activity heatmap.
- Cáº£i tiáº¿n nhÃ£n risk báº±ng rule káº¿t há»£p sleep, BPM, resting heart rate, BMI, mood vÃ  activity.
- Bá»• sung validation data quality:
  - `id` khÃ´ng null.
  - `date` parse Ä‘Æ°á»£c.
  - `steps`, `calories`, `distance` khÃ´ng Ã¢m.
  - Gold báº¯t buá»™c cÃ³ `activity_score` vÃ  `Health_Risk_Level`.
- Cáº£i tiáº¿n ML:
  - LÆ°u feature list kÃ¨m model.
  - DÃ¹ng Spark MLlib `Pipeline`.
  - ThÃªm confusion matrix.
  - Cross-validation theo user.
  - BÃ¡o cÃ¡o bias/subgroup theo age, gender, BMI.
- TÄƒng kháº£ nÄƒng quan sÃ¡t há»‡ thá»‘ng:
  - Health check process streaming.
  - Log táº­p trung.
  - Metric latency tá»« Kafka Ä‘áº¿n Gold/PostgreSQL.

## 14. Káº¿t luáº­n

Há»‡ thá»‘ng Big Data Healthcare Pipeline Ä‘Ã£ xÃ¢y dá»±ng Ä‘Æ°á»£c má»™t quy trÃ¬nh end-to-end tá»« dá»¯ liá»‡u Fitbit/SEMA raw Ä‘áº¿n dashboard vÃ  Machine Learning. Tá»« file CSV ban Ä‘áº§u, há»‡ thá»‘ng Ä‘Ã£ mÃ´ phá»ng streaming báº±ng Kafka, xá»­ lÃ½ báº±ng Spark Structured Streaming, lÆ°u trá»¯ theo Bronze/Silver/Gold, phá»¥c vá»¥ báº±ng PostgreSQL, trá»±c quan hÃ³a báº±ng Grafana/Streamlit vÃ  huáº¥n luyá»‡n Random Forest trÃªn táº§ng Gold.

Nhá»¯ng káº¿t quáº£ Ä‘Ã£ Ä‘áº¡t Ä‘Æ°á»£c cho tháº¥y há»‡ thá»‘ng phÃ¹ há»£p vá»›i má»¥c tiÃªu Ä‘á»“ Ã¡n ká»¹ thuáº­t dá»¯ liá»‡u: minh há»a cÃ¡ch thiáº¿t káº¿ má»™t pipeline Big Data local cÃ³ ingestion, ETL, data lake, serving, visualization, orchestration vÃ  ML. Äiá»ƒm cáº§n trÃ¬nh bÃ y tháº­n trá»ng lÃ  nhÃ£n `Health_Risk_Level` vÃ  káº¿t quáº£ model hiá»‡n chá»‰ mang tÃ­nh mÃ´ phá»ng ká»¹ thuáº­t, khÃ´ng pháº£i káº¿t luáº­n y khoa tháº­t.

CÃ¢u tÃ³m táº¯t cÃ³ thá»ƒ dÃ¹ng khi báº£o vá»‡:

> Dá»± Ã¡n nÃ y xÃ¢y dá»±ng má»™t pipeline Big Data gáº§n thá»i gian thá»±c cho dá»¯ liá»‡u Fitbit/SEMA, trong Ä‘Ã³ dá»¯ liá»‡u Ä‘Æ°á»£c Ä‘Æ°a tá»« CSV vÃ o Kafka, xá»­ lÃ½ báº±ng Spark theo mÃ´ hÃ¬nh Medallion, phá»¥c vá»¥ qua PostgreSQL/Grafana vÃ  Ä‘Æ°á»£c dÃ¹ng Ä‘á»ƒ minh há»a huáº¥n luyá»‡n Random Forest trÃªn táº§ng Gold. Há»‡ thá»‘ng táº­p trung vÃ o quy trÃ¬nh ká»¹ thuáº­t dá»¯ liá»‡u vÃ  phÃ¢n tÃ­ch mÃ´ phá»ng, khÃ´ng pháº£i cÃ´ng cá»¥ cháº©n Ä‘oÃ¡n y khoa.



