# TÃ i liá»‡u chi tiáº¿t dá»± Ã¡n Big Data Healthcare Pipeline

## 1. Tá»•ng quan dá»± Ã¡n

Dá»± Ã¡n nÃ y xÃ¢y dá»±ng má»™t pipeline Big Data cho dá»¯ liá»‡u sá»©c khá»e thu tháº­p tá»« Fitbit/SEMA theo kiáº¿n trÃºc streaming gáº§n thá»i gian thá»±c. Há»‡ thá»‘ng mÃ´ phá»ng luá»“ng dá»¯ liá»‡u tá»« thiáº¿t bá»‹ Ä‘eo báº±ng cÃ¡ch Ä‘á»c file CSV gá»‘c, Ä‘áº©y tá»«ng báº£n ghi vÃ o Kafka, xá»­ lÃ½ báº±ng Spark Structured Streaming, lÆ°u káº¿t quáº£ theo mÃ´ hÃ¬nh Medallion Lakehouse gá»“m Bronze, Silver vÃ  Gold, sau Ä‘Ã³ Ä‘áº©y dá»¯ liá»‡u Gold vÃ o PostgreSQL Ä‘á»ƒ Grafana cÃ³ thá»ƒ trá»±c quan hÃ³a.

TÃªn logic cá»§a dá»± Ã¡n trong README lÃ  `Big Data Healthcare Pipeline`, láº¥y cáº£m há»©ng tá»« kiáº¿n trÃºc DeltaTrace/Medallion. Trong code, á»©ng dá»¥ng Spark cÃ³ tÃªn `HealthCare_Medallion_Streaming`, DAG Airflow cÃ³ tÃªn `fitbit_medallion_pipeline`.

Má»¥c tiÃªu chÃ­nh:

- MÃ´ phá»ng ingestion dá»¯ liá»‡u Fitbit theo streaming.
- Xá»­ lÃ½ dá»¯ liá»‡u sá»©c khá»e theo tá»«ng micro-batch báº±ng Spark.
- LÃ m sáº¡ch vÃ  chuáº©n hÃ³a dá»¯ liá»‡u theo cÃ¡c táº§ng Bronze, Silver, Gold.
- Táº¡o feature `activity_score` vÃ  nhÃ£n `Health_Risk_Level`.
- Huáº¥n luyá»‡n mÃ´ hÃ¬nh Random Forest Ä‘á»ƒ dá»± Ä‘oÃ¡n má»©c rá»§i ro sá»©c khá»e.
- Äáº©y dá»¯ liá»‡u phá»¥c vá»¥ lÃªn PostgreSQL cho Grafana dashboard.
- Cung cáº¥p Airflow DAG Ä‘á»ƒ Ä‘iá»u phá»‘i pipeline.

## 2. Stack cÃ´ng nghá»‡

Dá»± Ã¡n sá»­ dá»¥ng cÃ¡c cÃ´ng nghá»‡ sau:

| NhÃ³m | CÃ´ng nghá»‡ | Vai trÃ² |
| --- | --- | --- |
| Container | Docker, Docker Compose | ÄÃ³ng gÃ³i vÃ  cháº¡y toÃ n bá»™ há»‡ sinh thÃ¡i local |
| Message broker | Apache Kafka, Zookeeper | Nháº­n dá»¯ liá»‡u streaming tá»« producer |
| Xá»­ lÃ½ Big Data | Apache Spark 3.5.1, Spark Structured Streaming | Äá»c Kafka, ETL, ghi Parquet |
| Notebook/runtime Python | Jupyter PySpark Notebook | MÃ´i trÆ°á»ng cháº¡y producer, serving layer, notebook |
| Storage | Local mounted folder `/data`, Parquet | Data lake gá»“m raw/bronze/silver/gold |
| Database serving | PostgreSQL 13 | LÆ°u báº£ng phá»¥c vá»¥ dashboard |
| Dashboard | Grafana | Trá»±c quan hÃ³a dá»¯ liá»‡u tá»« PostgreSQL |
| Orchestration | Apache Airflow 2.7.1 | Äiá»u phá»‘i task kiá»ƒm tra data, producer, Spark ETL |
| Machine Learning | Spark MLlib, Spark ML persistence | Huáº¥n luyá»‡n vÃ  lÆ°u model dá»± Ä‘oÃ¡n rá»§i ro |
| NgÃ´n ngá»¯ | Python, PowerShell, YAML | Code ETL/ML/serving, script váº­n hÃ nh, compose |

## 3. Cáº¥u trÃºc thÆ° má»¥c

```text
DLL/
â”œâ”€â”€ README.md
â”œâ”€â”€ docker-compose.yml
â”œâ”€â”€ dags/
â”‚   â””â”€â”€ fitbit_pipeline_dag.py
â”œâ”€â”€ data/
â”‚   â”œâ”€â”€ raw/
â”‚   â”‚   â””â”€â”€ hourly_fitbit_sema_df_unprocessed.csv
â”‚   â”œâ”€â”€ bronze/
â”‚   â”œâ”€â”€ silver/
â”‚   â”œâ”€â”€ gold/
â”‚   â”œâ”€â”€ checkpoints/
â”‚   â””â”€â”€ models/
â”‚       â””â”€â”€ random_forest/<model_run_id>/spark_model
â”œâ”€â”€ docs/
â”‚   â”œâ”€â”€ technical/
â”‚   â”‚   â”œâ”€â”€ PROJECT_DOCUMENTATION.md
â”‚   â”‚   â””â”€â”€ MODEL_MEDICAL_INTERPRETATION.md
â”‚   â”œâ”€â”€ report/
â”‚   â”‚   â”œâ”€â”€ DoAn.docx
â”‚   â”‚   â”œâ”€â”€ HUONG_DAN_HINH_BAO_CAO.md
â”‚   â”‚   â”œâ”€â”€ drafts/
â”‚   â”‚   â””â”€â”€ backups/
â”‚   â””â”€â”€ references/
â”œâ”€â”€ scripts/
â”‚   â”œâ”€â”€ 1_reset_system.ps1
â”‚   â”œâ”€â”€ 2_start_demo.ps1
â”‚   â”œâ”€â”€ 3_stop_system.ps1
â”‚   â””â”€â”€ initialize_data_folders.ps1
â”œâ”€â”€ tools/
â”‚   â””â”€â”€ docker-portable/
â”œâ”€â”€ notebooks/
â””â”€â”€ src/
    â”œâ”€â”€ config.py
    â”œâ”€â”€ ingestion/
    â”‚   â””â”€â”€ kafka_producer.py
    â”œâ”€â”€ processing/
    â”‚   â”œâ”€â”€ spark_etl.py
    â”‚   â””â”€â”€ serving_layer.py
    â””â”€â”€ ai_model/
        â””â”€â”€ train_model.py
```

Ghi chÃº:

- `data/raw` chá»©a dá»¯ liá»‡u CSV gá»‘c.
- `data/bronze`, `data/silver`, `data/gold` chá»©a dá»¯ liá»‡u Parquet Ä‘Ã£ sinh ra.
- `data/checkpoints/etl` chá»©a checkpoint cá»§a Spark Structured Streaming.
- `data/models` chá»©a model Ä‘Ã£ train.
- `docs` chá»©a tÃ i liá»‡u ká»¹ thuáº­t, bÃ¡o cÃ¡o vÃ  tÃ i liá»‡u tham kháº£o.
- `scripts` chá»©a cÃ¡c lá»‡nh váº­n hÃ nh PowerShell cháº¡y tá»« thÆ° má»¥c gá»‘c `DLL`.
- `tools/docker-portable` chá»©a bá»™ Docker CLI táº£i kÃ¨m, tÃ¡ch khá»i mÃ£ nguá»“n.
- `notebooks` hiá»‡n khÃ´ng cÃ³ file notebook trong workspace.
- CÃ¡c file `__pycache__` lÃ  artifact Python runtime, khÃ´ng pháº£i mÃ£ nguá»“n chÃ­nh.

## 4. Kiáº¿n trÃºc tá»•ng thá»ƒ

Luá»“ng xá»­ lÃ½ chÃ­nh:

```text
CSV raw
  â†“
Kafka Producer Python
  â†“
Kafka topic: fitbit_hourly_raw
  â†“
Spark Structured Streaming
  â†“
Bronze Parquet
  â†“
Silver Parquet
  â†“
Gold Parquet
  â†“
PostgreSQL table: gold_health_data
  â†“
Grafana dashboard
```

Song song vá»›i pipeline trÃªn, Airflow cÃ³ thá»ƒ Ä‘iá»u phá»‘i viá»‡c kiá»ƒm tra file nguá»“n, khá»Ÿi Ä‘á»™ng Kafka producer vÃ  khá»Ÿi Ä‘á»™ng Spark ETL. Script PowerShell cung cáº¥p cÃ¡ch reset, start demo vÃ  stop há»‡ thá»‘ng nhanh trÃªn Windows.

## 5. Docker Compose vÃ  cÃ¡c service

File `docker-compose.yml` Ä‘á»‹nh nghÄ©a cÃ¡c service sau.

### 5.1. `zookeeper`

- Image: `confluentinc/cp-zookeeper:7.5.0`
- Container: `dll-zookeeper`
- Port: `2181:2181`
- Vai trÃ²: quáº£n lÃ½ metadata cho Kafka.

### 5.2. `kafka`

- Image: `confluentinc/cp-kafka:7.5.0`
- Container: `dll-kafka`
- Depends on: `zookeeper`
- Ports:
  - `9092:9092` cho giao tiáº¿p ná»™i bá»™ Docker.
  - `29092:29092` cho host local.
- Advertised listeners:
  - `PLAINTEXT://dll-kafka:9092`
  - `PLAINTEXT_HOST://localhost:29092`
- Vai trÃ²: nháº­n message tá»« producer trÃªn topic `fitbit_hourly_raw`.

### 5.3. `spark-master`

- Image: `spark:3.5.1`
- Container: `dll-spark-master`
- Command: cháº¡y Spark Master.
- Ports:
  - `8080:8080` cho Spark Master UI.
  - `7077:7077` cho Spark cluster endpoint.
- Volumes:
  - `./data:/data`
  - `./src:/opt/project/src`
  - `./notebooks:/opt/project/notebooks`

### 5.4. `spark-worker`

- Image: `spark:3.5.1`
- Container: `dll-spark-worker`
- Depends on: `spark-master`
- Command: káº¿t ná»‘i worker vÃ o `spark://dll-spark-master:7077`.
- Volumes giá»‘ng Spark Master.

### 5.5. `jupyter`

- Image: `quay.io/jupyter/pyspark-notebook:latest`
- Container: `dll-jupyter`
- Port: `8888:8888`
- Token: `123`
- Volumes:
  - `./data:/data`
  - `./src:/home/jovyan/work/src`
  - `./notebooks:/home/jovyan/work/notebooks`
- Vai trÃ²: cháº¡y Python producer, serving layer vÃ  cÃ³ thá»ƒ dÃ¹ng notebook Ä‘á»ƒ phÃ¢n tÃ­ch.

### 5.6. `dll-postgres`

- Image: `postgres:13`
- Container: `dll-postgres`
- Port: `5432:5432`
- Database:
  - User: `admin`
  - Password: `${POSTGRES_PASSWORD}` from `.env`
  - DB: `healthcaredb`
- Volume: `postgres_data:/var/lib/postgresql/data`
- Vai trÃ²: lÆ°u báº£ng `gold_health_data`.

### 5.7. `dll-grafana`

- Image: `grafana/grafana:latest`
- Container: `dll-grafana`
- Port: `3000:3000`
- Admin password: `${GRAFANA_ADMIN_PASSWORD}` from `.env`
- Depends on: `dll-postgres`
- Volume: `grafana_data:/var/lib/grafana`
- Vai trÃ²: dashboard/visualization.

### 5.8. `dll-airflow`

- Image: `apache/airflow:2.7.1-python3.10`
- Container: `dll-airflow`
- User: `root`
- Port: `8081:8081`
- Volumes:
  - `./dags:/opt/airflow/dags`
  - `./data:/opt/airflow/data`
  - `/var/run/docker.sock:/var/run/docker.sock`
- Vai trÃ²: cháº¡y Airflow standalone vÃ  Ä‘iá»u phá»‘i pipeline.
- Äiá»ƒm Ä‘áº·c biá»‡t: container tá»± táº£i Docker CLI, chmod docker socket, migrate DB, táº¡o user admin vÃ  cháº¡y `airflow standalone`.

ThÃ´ng tin Ä‘Äƒng nháº­p Airflow:

- URL: `http://localhost:8081`
- Username: `admin`
- Password: `${AIRFLOW_ADMIN_PASSWORD}` from `.env`

ThÃ´ng tin Ä‘Äƒng nháº­p Grafana:

- URL: `http://localhost:3000`
- Username máº·c Ä‘á»‹nh: `admin`
- Password: `${GRAFANA_ADMIN_PASSWORD}` from `.env`

Jupyter:

- URL: `http://localhost:8888`
- Token: `123`

## 6. Dá»¯ liá»‡u Ä‘áº§u vÃ o

File Ä‘áº§u vÃ o:

```text
data/raw/hourly_fitbit_sema_df_unprocessed.csv
```

ThÃ´ng tin ghi nháº­n trong workspace:

- KÃ­ch thÆ°á»›c file: khoáº£ng 21.1 MB.
- Sá»‘ dÃ²ng dá»¯ liá»‡u: 159,508 records.
- Sá»‘ user duy nháº¥t: 71 users.
- Khoáº£ng ngÃ y: tá»« `2021-04-08` Ä‘áº¿n `2022-01-22`.
- File cÃ³ má»™t cá»™t Ä‘áº§u khÃ´ng cÃ³ header, PowerShell tá»± Ä‘áº·t tÃªn lÃ  `H1`; trong Spark/Pandas cÃ³ thá»ƒ xuáº¥t hiá»‡n nhÆ° `Unnamed: 0`.

Má»™t sá»‘ user cÃ³ sá»‘ báº£n ghi nhiá»u nháº¥t trong file raw:

| User id | Sá»‘ báº£n ghi |
| --- | ---: |
| `621e301e67b776a240608a72` | 5901 |
| `621e367e67b776a24087d75d` | 5833 |
| `621e346f67b776a24081744f` | 5833 |
| `621e342e67b776a2404ce460` | 5329 |
| `621e32d967b776a240627414` | 3877 |
| `621e34ca67b776a240be3b69` | 3186 |
| `621e34ec67b776a240d60873` | 3131 |
| `621e2efa67b776a2409dd1c3` | 3104 |
| `621e36dd67b776a240ce9a45` | 3023 |
| `621e34db67b776a240c9c2be` | 2856 |

### 6.1. CÃ¡c cá»™t trong CSV raw

Theo dÃ²ng máº«u Ä‘áº§u tiÃªn, CSV cÃ³ cÃ¡c cá»™t sau:

| Cá»™t | Ã nghÄ©a dá»± kiáº¿n |
| --- | --- |
| `H1`/`Unnamed: 0` | Chá»‰ sá»‘ dÃ²ng/metadata thá»«a |
| `id` | MÃ£ ngÆ°á»i dÃ¹ng |
| `date` | NgÃ y ghi nháº­n |
| `hour` | Giá» trong ngÃ y |
| `temperature` | Nhiá»‡t Ä‘á»™ hoáº·c sensor temperature |
| `badgeType` | Loáº¡i badge/nhÃ£n hoáº¡t Ä‘á»™ng, nhiá»u giÃ¡ trá»‹ rá»—ng |
| `calories` | NÄƒng lÆ°á»£ng tiÃªu hao |
| `distance` | QuÃ£ng Ä‘Æ°á»ng |
| `activityType` | Loáº¡i hoáº¡t Ä‘á»™ng |
| `bpm` | Nhá»‹p tim |
| `mindfulness_session` | CÃ³/khÃ´ng cÃ³ phiÃªn mindfulness |
| `scl_avg` | Chá»‰ sá»‘ SCL trung bÃ¬nh, bá»‹ loáº¡i bá» á»Ÿ táº§ng Silver |
| `steps` | Sá»‘ bÆ°á»›c |
| `minutes_in_default_zone_1` | Sá»‘ phÃºt trong vÃ¹ng nhá»‹p tim zone 1 |
| `minutes_below_default_zone_1` | Sá»‘ phÃºt dÆ°á»›i zone 1 |
| `minutes_in_default_zone_2` | Sá»‘ phÃºt trong zone 2 |
| `minutes_in_default_zone_3` | Sá»‘ phÃºt trong zone 3 |
| `age` | NhÃ³m tuá»•i |
| `gender` | Giá»›i tÃ­nh |
| `bmi` | BMI dáº¡ng chuá»—i, vÃ­ dá»¥ `<19` |
| `step_goal` | Má»¥c tiÃªu sá»‘ bÆ°á»›c |
| `min_goal` | Má»¥c tiÃªu tá»‘i thiá»ƒu |
| `max_goal` | Má»¥c tiÃªu tá»‘i Ä‘a |
| `step_goal_label` | NhÃ£n má»¥c tiÃªu sá»‘ bÆ°á»›c |
| `ALERT` | Tráº¡ng thÃ¡i/cáº£m xÃºc alert |
| `HAPPY` | Tráº¡ng thÃ¡i happy |
| `NEUTRAL` | Tráº¡ng thÃ¡i neutral |
| `RESTED/RELAXED` | Tráº¡ng thÃ¡i rested/relaxed |
| `SAD` | Tráº¡ng thÃ¡i sad |
| `TENSE/ANXIOUS` | Tráº¡ng thÃ¡i tense/anxious |
| `TIRED` | Tráº¡ng thÃ¡i tired |
| `ENTERTAINMENT` | Ngá»¯ cáº£nh entertainment |
| `GYM` | Ngá»¯ cáº£nh gym |
| `HOME` | Ngá»¯ cáº£nh home |
| `HOME_OFFICE` | Ngá»¯ cáº£nh home office |
| `OTHER` | Ngá»¯ cáº£nh other |
| `OUTDOORS` | Ngá»¯ cáº£nh outdoors |
| `TRANSIT` | Ngá»¯ cáº£nh transit |
| `WORK/SCHOOL` | Ngá»¯ cáº£nh work/school |

LÆ°u Ã½ quan trá»ng: code ETL cÃ³ nháº¯c Ä‘áº¿n cÃ¡c cá»™t `BMI`, `resting_hr`, `sleep_duration`, `active_minutes`, `spo2`, `stress_score`, `RESTLESS`. Trong file raw máº«u Ä‘á»c Ä‘Æ°á»£c, cá»™t BMI Ä‘ang lÃ  `bmi` chá»¯ thÆ°á»ng, vÃ  khÃ´ng tháº¥y rÃµ `sleep_duration`, `resting_hr`, `active_minutes`, `RESTLESS`. VÃ¬ váº­y má»™t sá»‘ logic chá»‰ cháº¡y náº¿u cá»™t Ä‘Ã³ tá»“n táº¡i.

## 7. Cáº¥u hÃ¬nh chung trong `src/config.py`

File `src/config.py` quy Ä‘á»‹nh:

- Tá»± Ä‘á»™ng xÃ¡c Ä‘á»‹nh `DATA_DIR`:
  - Náº¿u tá»“n táº¡i `/data`, script Ä‘ang cháº¡y trong container Docker.
  - Náº¿u khÃ´ng, láº¥y thÆ° má»¥c `data` trong repo local.
- `RAW_DATA_PATH`: `data/raw/hourly_fitbit_sema_df_unprocessed.csv`.
- `KAFKA_BOOTSTRAP_SERVERS`: `['dll-kafka:9092']`.
- `KAFKA_TOPIC_RAW`: `fitbit_hourly_raw`.
- `TOP_7_USERS`: danh sÃ¡ch 7 user Ä‘Æ°á»£c producer lá»c Ä‘á»ƒ stream.

Danh sÃ¡ch `TOP_7_USERS` trong code:

```text
621e2fce67b776a240279baa
621e32af67b776a24045b4cf
621e366567b776a24076a727
621e2f3967b776a240c654db
621e33b067b776a240f39e56
621e329067b776a2402ffad2
621e326767b776a24012e179
```

Vai trÃ² cá»§a danh sÃ¡ch nÃ y lÃ  giáº£m dá»¯ liá»‡u demo, chá»‰ stream má»™t nhÃ³m user cá»¥ thá»ƒ thay vÃ¬ toÃ n bá»™ 159,508 records.

## 8. ThÃ nh pháº§n Ingestion: `src/ingestion/kafka_producer.py`

File nÃ y lÃ  producer Ä‘á»c CSV vÃ  Ä‘áº©y message vÃ o Kafka.

### 8.1. Luá»“ng xá»­ lÃ½

1. Import `config`.
2. Táº¡o Kafka producer vá»›i:
   - `bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS`
   - `value_serializer=json_serializer`
3. Äá»c CSV tá»« `config.RAW_DATA_PATH`.
4. XÃ¡c Ä‘á»‹nh cá»™t user:
   - Æ¯u tiÃªn cá»™t `id`.
   - Náº¿u khÃ´ng cÃ³ `id`, láº¥y cá»™t Ä‘áº§u tiÃªn.
5. Lá»c dá»¯ liá»‡u chá»‰ gá»“m cÃ¡c user trong `config.TOP_7_USERS`.
6. Chuyá»ƒn cÃ¡c giÃ¡ trá»‹ NaN cá»§a Pandas thÃ nh `None` Ä‘á»ƒ JSON/Kafka nháº­n Ä‘Æ°á»£c.
7. Láº·p qua tá»«ng row:
   - Chuyá»ƒn row thÃ nh dict.
   - Gá»­i vÃ o topic `fitbit_hourly_raw`.
   - Sleep `0.3` giÃ¢y Ä‘á»ƒ mÃ´ phá»ng streaming real-time.

### 8.2. Äá»‹nh dáº¡ng message Kafka

Má»—i message lÃ  má»™t JSON object Ä‘áº¡i diá»‡n cho má»™t record Fitbit theo schema CSV gá»‘c. Producer khÃ´ng sá»­a schema, khÃ´ng rename cá»™t, khÃ´ng Ã©p kiá»ƒu trÆ°á»›c khi gá»­i.

VÃ­ dá»¥ logic serializer:

```python
def json_serializer(data):
    return json.dumps(data).encode('utf-8')
```

### 8.3. Lá»—i cÃ³ thá»ƒ gáº·p

- KhÃ´ng káº¿t ná»‘i Ä‘Æ°á»£c Kafka broker `dll-kafka:9092`.
- KhÃ´ng tÃ¬m tháº¥y file CSV trong `/data/raw` hoáº·c `data/raw`.
- Náº¿u CSV Ä‘á»•i tÃªn cá»™t user khÃ´ng pháº£i `id`, producer sáº½ láº¥y cá»™t Ä‘áº§u tiÃªn; Ä‘iá»u nÃ y cÃ³ thá»ƒ sai náº¿u cá»™t Ä‘áº§u lÃ  index.
- Producer gá»­i tá»«ng dÃ²ng cÃ³ `sleep(0.3)`, nÃªn náº¿u dá»¯ liá»‡u nhiá»u, quÃ¡ trÃ¬nh demo cÃ³ thá»ƒ cháº¡y lÃ¢u.

## 9. ThÃ nh pháº§n Processing: `src/processing/spark_etl.py`

ÄÃ¢y lÃ  file quan trá»ng nháº¥t cá»§a dá»± Ã¡n. NÃ³ Ä‘á»c Kafka streaming vÃ  xá»­ lÃ½ cáº£ 3 táº§ng Medallion trong má»™t hÃ m `foreachBatch`.

### 9.1. ÄÆ°á»ng dáº«n

Trong container Spark:

```text
DATA_DIR = /data
BRONZE_PATH = /data/bronze
SILVER_PATH = /data/silver
GOLD_PATH = /data/gold
CHECKPOINT_PATH = /data/checkpoints/etl
```

Checkpoint báº¯t buá»™c Ä‘á»ƒ Spark lÆ°u offset/tráº¡ng thÃ¡i vÃ  cÃ³ kháº£ nÄƒng fault tolerance.

### 9.2. Spark Session

á»¨ng dá»¥ng khá»Ÿi táº¡o:

```python
SparkSession.builder.appName("HealthCare_Medallion_Streaming").getOrCreate()
```

Log level Ä‘Æ°á»£c set thÃ nh `WARN` Ä‘á»ƒ giáº£m nhiá»u log.

### 9.3. Schema

Spark Ä‘á»c schema Ä‘á»™ng tá»« CSV gá»‘c:

```python
json_schema = spark.read.csv(raw_csv_path, header=True, inferSchema=True).schema
```

Sau Ä‘Ã³ Kafka value Ä‘Æ°á»£c cast sang string vÃ  parse báº±ng:

```python
from_json(col("value").cast("string"), json_schema).alias("data")
```

CÃ¡ch nÃ y giÃºp schema Kafka message khá»›p vá»›i CSV gá»‘c, nhÆ°ng cÅ©ng cÃ³ rá»§i ro: náº¿u producer gá»­i field khÃ¡c tÃªn/case vá»›i schema CSV, cá»™t Ä‘Ã³ sáº½ bá»‹ null.

### 9.4. Kafka consumer

Spark Ä‘á»c stream:

```text
format: kafka
bootstrap servers: dll-kafka:9092
subscribe: fitbit_hourly_raw
startingOffsets: earliest
```

`startingOffsets=earliest` nghÄ©a lÃ  khi checkpoint má»›i, Spark sáº½ Ä‘á»c tá»« Ä‘áº§u topic.

### 9.5. Xá»­ lÃ½ micro-batch

HÃ m `process_micro_batch(batch_df, batch_id)` Ä‘Æ°á»£c gá»i cho má»—i micro-batch.

Náº¿u batch rá»—ng, hÃ m return sá»›m.

Náº¿u cÃ³ dá»¯ liá»‡u:

1. Ghi Bronze.
2. LÃ m sáº¡ch vÃ  ghi Silver.
3. Táº¡o feature/label vÃ  ghi Gold.

### 9.6. Táº§ng Bronze

Bronze lÆ°u nguyÃªn báº£n dá»¯ liá»‡u Ä‘Ã£ parse tá»« Kafka:

```python
batch_df.write.mode("append").parquet(BRONZE_PATH)
```

Äáº·c Ä‘iá»ƒm:

- LÆ°u dá»¯ liá»‡u gáº§n raw.
- KhÃ´ng drop cá»™t.
- KhÃ´ng lÃ m sáº¡ch.
- DÃ¹ng Ä‘á»ƒ audit/replay.

### 9.7. Táº§ng Silver

Silver lÃ  táº§ng lÃ m sáº¡ch vÃ  chuáº©n hÃ³a.

#### Drop cá»™t rÃ¡c

Danh sÃ¡ch cá»™t bá»‹ loáº¡i náº¿u tá»“n táº¡i:

```text
spo2
stress_score
badgeType
scl_avg
step_goal
min_goal
max_goal
Unnamed: 0
```

LÆ°u Ã½: CSV máº«u cÃ³ cá»™t Ä‘áº§u khÃ´ng header Ä‘Æ°á»£c PowerShell gá»i lÃ  `H1`; Pandas thÆ°á»ng cÃ³ thá»ƒ gá»i lÃ  `Unnamed: 0`. Náº¿u Spark infer ra tÃªn khÃ¡c, cá»™t index thá»«a cÃ³ thá»ƒ chÆ°a bá»‹ drop.

#### Chuáº©n hÃ³a BMI

Náº¿u cÃ³ cá»™t `BMI`, code chuyá»ƒn giÃ¡ trá»‹ `<19` thÃ nh `18.9`, sau Ä‘Ã³ cast float:

```python
df_silver = df_silver.withColumn(
    "BMI",
    when(col("BMI") == "<19", "18.9").otherwise(col("BMI")).cast("float")
)
```

LÆ°u Ã½: file raw Ä‘ang cÃ³ cá»™t `bmi` chá»¯ thÆ°á»ng, nÃªn logic `BMI` cÃ³ thá»ƒ khÃ´ng cháº¡y náº¿u schema giá»¯ nguyÃªn chá»¯ thÆ°á»ng.

#### Chuáº©n hÃ³a sleep duration

Náº¿u cÃ³ cá»™t `sleep_duration`, code cast float vÃ  chia cho 60000:

```python
sleep_duration = sleep_duration_ms / 60000
```

Ã nghÄ©a: Ä‘á»•i mili-giÃ¢y sang phÃºt.

#### Imputation

CÃ¡c cá»™t váº­n Ä‘á»™ng Ä‘Æ°á»£c fill null báº±ng 0:

```text
steps
calories
distance
active_minutes
```

CÃ¡c cá»™t sinh tá»“n/sleep Ä‘Æ°á»£c fill null báº±ng median theo user trong batch:

```text
bpm
resting_hr
sleep_duration
```

Median Ä‘Æ°á»£c tÃ­nh báº±ng `percentile_approx(c, 0.5)` trÃªn window `partitionBy("id")`.

Sau khi lÃ m sáº¡ch, Silver Ä‘Æ°á»£c ghi append Parquet:

```python
df_silver.write.mode("append").parquet(SILVER_PATH)
```

### 9.8. Táº§ng Gold

Gold lÃ  táº§ng feature engineering vÃ  labeling.

#### Táº¡o `activity_score`

Náº¿u cÃ³ `steps` vÃ  `calories`:

```python
activity_score = steps + calories
```

#### Táº¡o `Health_Risk_Level`

Náº¿u cÃ³ `activity_score`, code dÃ¹ng `ntile(3)` sáº¯p xáº¿p theo `activity_score` giáº£m dáº§n:

```python
label_window = Window.orderBy(col("activity_score").desc())
Health_Risk_Level = ntile(3).over(label_window) - 1
```

NhÃ£n táº¡o ra:

| GiÃ¡ trá»‹ | TÃªn trong train_model | CÃ¡ch hiá»ƒu trong code |
| --- | --- | --- |
| `0` | Low Risk | NhÃ³m activity_score cao nháº¥t |
| `1` | Moderate Risk | NhÃ³m trung bÃ¬nh |
| `2` | High Risk | NhÃ³m activity_score tháº¥p nháº¥t |

LÆ°u Ã½: Ä‘Ã¢y lÃ  nhÃ£n mÃ´ phá»ng dá»±a trÃªn quantile/ntile, khÃ´ng pháº£i nhÃ£n y khoa tháº­t. Hoáº¡t Ä‘á»™ng cÃ ng tháº¥p thÃ¬ rá»§i ro cÃ ng cao theo logic nÃ y.

Gold Ä‘Æ°á»£c ghi append Parquet:

```python
df_gold.write.mode("append").parquet(GOLD_PATH)
```

## 10. Serving Layer: `src/processing/serving_layer.py`

File nÃ y Ä‘á»c dá»¯ liá»‡u Gold Parquet vÃ  ghi vÃ o PostgreSQL.

### 10.1. Äiá»u kiá»‡n cháº¡y

Script chá»‰ Ä‘Æ°á»£c thiáº¿t káº¿ Ä‘á»ƒ cháº¡y trong container cÃ³ `/data`. Náº¿u cháº¡y ngoÃ i host local, script in lá»—i vÃ  exit:

```text
Script nÃ y cáº§n cháº¡y bÃªn trong container Jupyter Ä‘á»ƒ truy cáº­p Ä‘Ãºng /data
```

### 10.2. Cáº¥u hÃ¬nh

```text
GOLD_PATH = /data/gold
DB_URL = ${POSTGRES_DB_URL}
```

### 10.3. Luá»“ng xá»­ lÃ½

1. Äá»c toÃ n bá»™ thÆ° má»¥c `/data/gold` báº±ng `pd.read_parquet`.
2. Táº¡o SQLAlchemy engine.
3. Ghi DataFrame vÃ o table `gold_health_data`.
4. DÃ¹ng `if_exists='replace'`, nghÄ©a lÃ  má»—i láº§n cháº¡y sáº½ thay tháº¿ toÃ n bá»™ báº£ng.

### 10.4. Vai trÃ² vá»›i Grafana

PostgreSQL table `gold_health_data` lÃ  Ä‘iá»ƒm phá»¥c vá»¥ BI. Grafana káº¿t ná»‘i vÃ o PostgreSQL vÃ  query báº£ng nÃ y Ä‘á»ƒ váº½ dashboard.

## 11. Machine Learning: `src/ai_model/train_model.py`

File nÃ y huáº¥n luyá»‡n model Random Forest dá»±a trÃªn táº§ng Gold.

### 11.1. ÄÆ°á»ng dáº«n

Náº¿u cháº¡y trong container:

```text
GOLD_DATA_PATH = /data/gold
MODEL_DIR = /data/models
MODEL_PATH = /data/models/random_forest/<model_run_id>/spark_model
```

Náº¿u cháº¡y local:

```text
data/gold
data/models/random_forest/<model_run_id>/spark_model
```

### 11.2. Luá»“ng huáº¥n luyá»‡n

1. Äá»c Parquet Gold báº±ng Pandas.
2. Fill null báº±ng 0.
3. Chá»n feature náº¿u tá»“n táº¡i.
4. Kiá»ƒm tra target `Health_Risk_Level`.
5. Train/test split vá»›i `test_size=0.2`, `random_state=42`.
6. Train `Spark RandomForestClassifier(numTrees=220, seed=42)`.
7. In accuracy vÃ  classification report.
8. In feature importance.
9. LÆ°u model báº±ng Spark ML persistence.

### 11.3. Feature dá»± kiáº¿n

Danh sÃ¡ch feature tiá»m nÄƒng:

```text
sleep_duration
bpm
resting_hr
distance
active_minutes
HAPPY
SAD
TENSE
ALERT
RESTLESS
```

Code chá»‰ giá»¯ láº¡i feature cÃ³ tá»“n táº¡i trong dataframe Gold.

LÆ°u Ã½ quan trá»ng:

- Code cÃ³ comment nÃ³i khÃ´ng dÃ¹ng `steps`, `calories`, `activity_score` lÃ m feature Ä‘á»ƒ trÃ¡nh leak nhÃ£n, vÃ¬ target Ä‘Æ°á»£c táº¡o trá»±c tiáº¿p tá»« `activity_score`.
- Target lÃ  `Health_Risk_Level`.
- Model Ä‘Ã£ tá»“n táº¡i trong workspace: `data/models/random_forest/<model_run_id>/spark_model`, kÃ­ch thÆ°á»›c khoáº£ng 3.94 MB, last modified `2026-05-12 23:41:25`.

## 12. Airflow DAG: `dags/fitbit_pipeline_dag.py`

DAG cÃ³ tÃªn:

```text
fitbit_medallion_pipeline
```

MÃ´ táº£:

```text
End-to-End Big Data Healthcare Pipeline
```

### 12.1. Default args

- Owner: `data_engineer`
- Start date: `2023-01-01`
- Retries: `1`
- Retry delay: `1 minute`
- Catchup: `False`
- Schedule interval: má»—i ngÃ y má»™t láº§n (`timedelta(days=1)`)

### 12.2. CÃ¡c task

#### Task 1: `check_source_data`

Lá»‡nh:

```bash
docker exec dll-jupyter test -f /data/raw/hourly_fitbit_sema_df_unprocessed.csv
```

Vai trÃ²: Ä‘áº£m báº£o file CSV raw tá»“n táº¡i trong container Jupyter.

#### Task 2: `run_kafka_producer`

Lá»‡nh:

```bash
docker exec -d dll-jupyter python /home/jovyan/work/src/ingestion/kafka_producer.py
```

Vai trÃ²: cháº¡y producer trong ná»n.

#### Task 3: `run_spark_etl`

Lá»‡nh:

```bash
docker exec -d dll-spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/project/src/processing/spark_etl.py
```

Vai trÃ²: cháº¡y Spark Structured Streaming trong ná»n.

### 12.3. Dependency

```text
check_source_data >> [run_kafka_producer, run_spark_etl]
```

Sau khi check file thÃ nh cÃ´ng, producer vÃ  Spark ETL Ä‘Æ°á»£c khá»Ÿi Ä‘á»™ng song song. Äiá»u nÃ y há»£p lÃ½ cho streaming vÃ¬ producer phÃ¡t data, Spark consumer Ä‘á»c data tá»« Kafka.

## 13. Script váº­n hÃ nh PowerShell

### 13.1. `scripts/1_reset_system.ps1`

Má»¥c Ä‘Ã­ch: reset data lake, database vÃ  Ä‘áº£m báº£o thÆ° viá»‡n cáº§n thiáº¿t.

CÃ¡c bÆ°á»›c:

1. XÃ³a `/data/bronze`, `/data/silver`, `/data/gold`, `/data/checkpoints` trong container Jupyter.
2. Drop table `gold_health_data` trong PostgreSQL.
3. CÃ i Ä‘áº·t Python packages trong Jupyter:
   - `kafka-python`
   - `psycopg2-binary`
   - `SQLAlchemy`
4. Táº£i/cache gÃ³i Spark Kafka:
   - `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`

### 13.2. `scripts/2_start_demo.ps1`

Má»¥c Ä‘Ã­ch: cháº¡y demo streaming.

CÃ¡c bÆ°á»›c:

1. Má»Ÿ cá»­a sá»• PowerShell má»›i cháº¡y Kafka producer:

```powershell
docker exec -it dll-jupyter python work/src/ingestion/kafka_producer.py
```

2. Sau 3 giÃ¢y, má»Ÿ cá»­a sá»• PowerShell má»›i cháº¡y Spark ETL:

```powershell
docker exec -u root -it dll-spark-master /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 `
  /opt/project/src/processing/spark_etl.py
```

3. Sau 10 giÃ¢y, láº·p vÃ´ háº¡n trong cá»­a sá»• chÃ­nh:

```powershell
docker exec -it dll-jupyter python work/src/processing/serving_layer.py
Start-Sleep -Seconds 5
```

Ã nghÄ©a: cá»© 5 giÃ¢y Ä‘á»c láº¡i Gold vÃ  replace table PostgreSQL Ä‘á»ƒ Grafana cÃ³ dá»¯ liá»‡u má»›i.

### 13.3. `scripts/3_stop_system.ps1`

Má»¥c Ä‘Ã­ch: dá»«ng demo streaming.

CÃ¡c bÆ°á»›c:

1. ÄÃ³ng cÃ¡c cá»­a sá»• PowerShell cÃ³ title `Kafka Producer` hoáº·c `Spark ETL Engine`.
2. Trong container Jupyter, kill tiáº¿n trÃ¬nh Python:

```powershell
docker exec dll-jupyter pkill -f python
```

3. Trong Spark Master, kill tiáº¿n trÃ¬nh `spark-submit`:

```powershell
docker exec dll-spark-master pkill -f spark-submit
```

## 14. Tráº¡ng thÃ¡i artifact dá»¯ liá»‡u hiá»‡n táº¡i

Trong workspace hiá»‡n cÃ³ cÃ¡c táº§ng dá»¯ liá»‡u Ä‘Ã£ sinh:

| Táº§ng | Sá»‘ file Parquet | Tá»•ng dung lÆ°á»£ng gáº§n Ä‘Ãºng |
| --- | ---: | ---: |
| `data/bronze` | 171 | 2.23 MB |
| `data/silver` | 613 | 4.99 MB |
| `data/gold` | 172 | 2.18 MB |

Cáº£ 3 thÆ° má»¥c `bronze`, `silver`, `gold` Ä‘á»u cÃ³ file `_SUCCESS`, cho tháº¥y cÃ¡c job ghi Parquet Ä‘Ã£ hoÃ n táº¥t thÃ nh cÃ´ng Ã­t nháº¥t má»™t láº§n.

ThÆ° má»¥c checkpoint:

- `data/checkpoints/etl`
- Sá»‘ file checkpoint ghi nháº­n: 406
- Vai trÃ²: lÆ°u metadata, offsets vÃ  commits cá»§a Spark Structured Streaming.

Model:

- `data/models/random_forest/<model_run_id>/spark_model`
- KÃ­ch thÆ°á»›c: khoáº£ng 3.94 MB
- ÄÃ¢y lÃ  Random Forest model Ä‘Ã£ Ä‘Æ°á»£c Spark ML persistence dump.

## 15. CÃ¡ch cháº¡y há»‡ thá»‘ng tá»« Ä‘áº§u

### 15.1. Khá»Ÿi Ä‘á»™ng container

```powershell
docker compose up -d
```

Chá» cÃ¡c service khá»Ÿi Ä‘á»™ng xong, kiá»ƒm tra:

```powershell
docker ps
```

### 15.2. Táº¡o Kafka topic náº¿u cáº§n

README cÅ© cÃ³ lá»‡nh:

```powershell
docker exec -it dll-kafka kafka-topics --create `
  --topic fitbit_hourly_raw `
  --bootstrap-server dll-kafka:9092 `
  --partitions 3 `
  --replication-factor 1
```

Náº¿u topic Ä‘Ã£ tá»“n táº¡i, Kafka sáº½ bÃ¡o lá»—i topic exists. Khi Ä‘Ã³ cÃ³ thá»ƒ bá» qua.

### 15.3. Reset há»‡ thá»‘ng demo

```powershell
.\scripts\1_reset_system.ps1
```

Script nÃ y xÃ³a cÃ¡c táº§ng Parquet/checkpoint vÃ  drop báº£ng PostgreSQL. Cáº§n cáº©n tháº­n vÃ¬ nÃ³ xÃ³a artifact Ä‘Ã£ sinh.

### 15.4. Cháº¡y demo streaming

```powershell
.\scripts\2_start_demo.ps1
```

Sau khi cháº¡y:

- Má»Ÿ Grafana: `http://localhost:3000`
- PostgreSQL datasource:
  - Host: `dll-postgres:5432` náº¿u cáº¥u hÃ¬nh trong Docker network.
  - DB: `healthcaredb`
  - User: `admin`
  - Password: `${POSTGRES_PASSWORD}` from `.env`
  - Table: `gold_health_data`

### 15.5. Dá»«ng demo

```powershell
.\scripts\3_stop_system.ps1
```

### 15.6. Dá»«ng toÃ n bá»™ Docker Compose

Náº¿u muá»‘n dá»«ng container:

```powershell
docker compose down
```

Náº¿u muá»‘n xÃ³a cáº£ volume PostgreSQL/Grafana thÃ¬ cáº§n thÃªm `-v`, nhÆ°ng thao tÃ¡c nÃ y sáº½ máº¥t database/dashboard local.

## 16. CÃ¡ch cháº¡y tá»«ng thÃ nh pháº§n thá»§ cÃ´ng

### 16.1. Producer

```powershell
docker exec -it dll-jupyter python /home/jovyan/work/src/ingestion/kafka_producer.py
```

Trong script start demo Ä‘ang dÃ¹ng Ä‘Æ°á»ng dáº«n rÃºt gá»n:

```powershell
docker exec -it dll-jupyter python work/src/ingestion/kafka_producer.py
```

### 16.2. Spark ETL

```powershell
docker exec -u root -it dll-spark-master /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 `
  /opt/project/src/processing/spark_etl.py
```

### 16.3. Serving layer

```powershell
docker exec -it dll-jupyter python /home/jovyan/work/src/processing/serving_layer.py
```

Hoáº·c:

```powershell
docker exec -it dll-jupyter python work/src/processing/serving_layer.py
```

### 16.4. Train model

```powershell
docker exec -it dll-jupyter python /home/jovyan/work/src/ai_model/train_model.py
```

## 17. MÃ´ hÃ¬nh Medallion trong dá»± Ã¡n

### 17.1. Bronze

Má»¥c tiÃªu:

- Giá»¯ dá»¯ liá»‡u raw Ä‘Ã£ parse tá»« Kafka.
- LÃ m nguá»“n audit, replay vÃ  so sÃ¡nh.

Äáº·c Ä‘iá»ƒm:

- Append-only.
- KhÃ´ng lÃ m sáº¡ch.
- Format: Parquet.

### 17.2. Silver

Má»¥c tiÃªu:

- Loáº¡i cá»™t khÃ´ng cáº§n thiáº¿t.
- Chuáº©n hÃ³a kiá»ƒu dá»¯ liá»‡u.
- Xá»­ lÃ½ missing values.

Biáº¿n Ä‘á»•i chÃ­nh:

- Drop cá»™t rÃ¡c.
- BMI `<19` thÃ nh `18.9` náº¿u cÃ³ cá»™t `BMI`.
- Sleep duration tá»« milliseconds sang minutes náº¿u cÃ³ cá»™t `sleep_duration`.
- Fill movement null báº±ng 0.
- Fill vitals null báº±ng median theo user trong batch.

### 17.3. Gold

Má»¥c tiÃªu:

- Táº¡o feature phá»¥c vá»¥ analytics/ML.
- Táº¡o nhÃ£n rá»§i ro sá»©c khá»e Ä‘á»ƒ demo model.
- LÃ m nguá»“n serving cho PostgreSQL/Grafana.

Biáº¿n Ä‘á»•i chÃ­nh:

- `activity_score = steps + calories`
- `Health_Risk_Level = ntile(3) theo activity_score desc - 1`

## 18. Báº£ng PostgreSQL `gold_health_data`

Báº£ng nÃ y Ä‘Æ°á»£c táº¡o bá»Ÿi `serving_layer.py`.

Äáº·c Ä‘iá»ƒm:

- Má»—i láº§n serving layer cháº¡y sáº½ replace toÃ n bá»™ báº£ng.
- Schema báº£ng phá»¥ thuá»™c vÃ o schema táº§ng Gold hiá»‡n táº¡i.
- ÄÃ¢y lÃ  báº£ng Grafana query trá»±c tiáº¿p.

Cá»™t quan trá»ng dá»± kiáº¿n:

- `id`
- `date`
- `hour`
- `temperature`
- `calories`
- `distance`
- `activityType`
- `bpm`
- `mindfulness_session`
- `steps`
- `minutes_in_default_zone_1`
- `minutes_below_default_zone_1`
- `minutes_in_default_zone_2`
- `minutes_in_default_zone_3`
- `age`
- `gender`
- `bmi` hoáº·c `BMI`
- cÃ¡c cá»™t cáº£m xÃºc/ngá»¯ cáº£nh náº¿u cÃ²n trong Silver
- `activity_score`
- `Health_Risk_Level`

## 19. CÃ¡c Ä‘iá»ƒm cáº§n chÃº Ã½ vá» cháº¥t lÆ°á»£ng code

### 19.1. Encoding tiáº¿ng Viá»‡t

Má»™t sá»‘ file hiá»‡n thá»‹ comment/log tiáº¿ng Viá»‡t bá»‹ mojibake trong terminal, vÃ­ dá»¥ kÃ½ tá»± cÃ³ dáº¥u bá»‹ hiá»‡n sai. Code váº«n cÃ³ thá»ƒ cháº¡y, nhÆ°ng README/comment/log nÃªn Ä‘Æ°á»£c chuáº©n hÃ³a vá» UTF-8 Ä‘á»ƒ dá»… Ä‘á»c vÃ  Ä‘á»ƒ báº£o vá»‡ Ä‘á»“ Ã¡n.

### 19.2. TÃªn cá»™t BMI khÃ´ng thá»‘ng nháº¥t

CSV máº«u cÃ³ cá»™t `bmi` chá»¯ thÆ°á»ng, trong khi Spark ETL xá»­ lÃ½ cá»™t `BMI` chá»¯ hoa. Náº¿u khÃ´ng rename, logic chuáº©n hÃ³a BMI sáº½ khÃ´ng cháº¡y.

Äá»ƒ cáº£i thiá»‡n, cÃ³ thá»ƒ thÃªm:

```python
if "bmi" in df_silver.columns and "BMI" not in df_silver.columns:
    df_silver = df_silver.withColumnRenamed("bmi", "BMI")
```

Hoáº·c xá»­ lÃ½ cáº£ hai cá»™t.

### 19.3. Feature train model cÃ³ thá»ƒ khÃ´ng tá»“n táº¡i

`train_model.py` tÃ¬m cÃ¡c feature nhÆ° `sleep_duration`, `resting_hr`, `active_minutes`, `TENSE`, `RESTLESS`, nhÆ°ng CSV máº«u khÃ´ng cháº¯c cÃ³ Ä‘áº§y Ä‘á»§ cÃ¡c cá»™t nÃ y. Code cÃ³ lá»c feature tá»“n táº¡i nÃªn khÃ´ng lá»—i ngay, nhÆ°ng náº¿u quÃ¡ Ã­t feature thÃ¬ model cÃ³ thá»ƒ kÃ©m Ã½ nghÄ©a.

### 19.4. Label lÃ  nhÃ£n mÃ´ phá»ng

`Health_Risk_Level` Ä‘Æ°á»£c táº¡o tá»« `activity_score`, khÃ´ng pháº£i nhÃ£n y khoa cÃ³ ground truth. VÃ¬ váº­y accuracy cá»§a model chá»‰ pháº£n Ã¡nh kháº£ nÄƒng há»c láº¡i nhÃ£n tá»« feature liÃªn quan, khÃ´ng chá»©ng minh kháº£ nÄƒng cháº©n Ä‘oÃ¡n/rá»§i ro sá»©c khá»e tháº­t.

### 19.5. `ntile` trÃªn window khÃ´ng partition

Trong streaming micro-batch, `Window.orderBy` khÃ´ng partition cÃ³ thá»ƒ táº¡o warning/chi phÃ­ lá»›n vÃ¬ gom dá»¯ liá»‡u trong batch vÃ o má»™t partition logic. Vá»›i demo nhá» thÃ¬ cháº¥p nháº­n Ä‘Æ°á»£c, nhÆ°ng vá»›i dá»¯ liá»‡u lá»›n cáº§n cÃ¡ch labeling/score khÃ¡c.

### 19.6. Serving layer replace table liÃªn tá»¥c

`df.to_sql(..., if_exists='replace')` má»—i 5 giÃ¢y cÃ³ thá»ƒ:

- LÃ m máº¥t index/permission/table metadata.
- GÃ¢y giáº­t dashboard náº¿u table bá»‹ drop/create láº¡i.
- KhÃ´ng phÃ¹ há»£p production.

HÆ°á»›ng tá»‘t hÆ¡n:

- Upsert theo khÃ³a `(id, date, hour)`.
- Ghi incremental.
- DÃ¹ng staging table rá»“i swap an toÃ n.

### 19.7. Airflow task cháº¡y ná»n khÃ³ kiá»ƒm soÃ¡t káº¿t thÃºc

DAG dÃ¹ng `docker exec -d` cho producer vÃ  Spark ETL, nÃªn Airflow chá»‰ biáº¿t Ä‘Ã£ khá»Ÿi Ä‘á»™ng lá»‡nh, khÃ´ng theo dÃµi job streaming sau Ä‘Ã³ cÃ²n sá»‘ng hay Ä‘Ã£ cháº¿t. Vá»›i production, cáº§n sensor/health check hoáº·c cháº¡y job theo operator/cÆ¡ cháº¿ quáº£n lÃ½ riÃªng.

### 19.8. Reset script xÃ³a dá»¯ liá»‡u

`scripts/1_reset_system.ps1` xÃ³a Bronze/Silver/Gold/checkpoints. Náº¿u cháº¡y nháº§m sáº½ máº¥t artifact pipeline hiá»‡n cÃ³.

### 19.9. Docker socket trong Airflow

Airflow mount `/var/run/docker.sock` vÃ  chmod 666. CÃ¡ch nÃ y tiá»‡n cho demo nhÆ°ng cÃ³ rá»§i ro báº£o máº­t, vÃ¬ container Airflow cÃ³ quyá»n Ä‘iá»u khiá»ƒn Docker host.

## 20. HÆ°á»›ng cáº£i tiáº¿n Ä‘á»ƒ Ä‘á»“ Ã¡n máº¡nh hÆ¡n

### 20.1. Chuáº©n hÃ³a schema

- Táº¡o má»™t file schema riÃªng cho raw data.
- Rename cá»™t ngay tá»« Ä‘áº§u: `bmi` -> `BMI`, `TENSE/ANXIOUS` -> `TENSE_ANXIOUS`, `RESTED/RELAXED` -> `RESTED_RELAXED`.
- Loáº¡i bá» cá»™t index thá»«a báº¥t ká»ƒ tÃªn lÃ  `H1`, `_c0`, `Unnamed: 0`.

### 20.2. TÃ¡ch job ETL

Hiá»‡n táº¡i Bronze, Silver, Gold náº±m trong cÃ¹ng `foreachBatch`. CÃ³ thá»ƒ tÃ¡ch:

- Kafka to Bronze.
- Bronze to Silver.
- Silver to Gold.

TÃ¡ch nhÆ° váº­y giá»‘ng README ban Ä‘áº§u hÆ¡n, dá»… debug tá»«ng táº§ng hÆ¡n.

### 20.3. DÃ¹ng Delta Lake/Iceberg

Dá»± Ã¡n Ä‘ang dÃ¹ng Parquet thuáº§n. Náº¿u muá»‘n giá»‘ng lakehouse hÆ¡n:

- DÃ¹ng Delta Lake Ä‘á»ƒ cÃ³ transaction log.
- Há»— trá»£ merge/upsert.
- Time travel.
- Schema evolution.

### 20.4. Cáº£i thiá»‡n nhÃ£n rá»§i ro

Thay vÃ¬ ntile theo `activity_score`, cÃ³ thá»ƒ:

- DÃ¹ng rule-based score káº¿t há»£p sleep, resting heart rate, bpm, activity, mood.
- DÃ¹ng label tháº­t náº¿u dataset cÃ³.
- DÃ¹ng unsupervised clustering Ä‘á»ƒ tÃ¬m nhÃ³m hÃ nh vi.

### 20.5. Cáº£i thiá»‡n ML pipeline

- LÆ°u cáº£ feature list kÃ¨m model.
- DÃ¹ng `Pipeline` cá»§a Spark MLlib.
- ThÃªm preprocessing cho categorical feature.
- Táº¡o confusion matrix vÃ  cross-validation.
- Log model metrics ra file.

### 20.6. Cáº£i thiá»‡n serving

- Táº¡o schema SQL rÃµ rÃ ng.
- Upsert incremental.
- Táº¡o view cho Grafana:
  - daily summary theo user.
  - risk distribution.
  - activity trend.
  - heart rate trend.

### 20.7. ThÃªm dashboard máº«u

Grafana cÃ³ thá»ƒ cÃ³ cÃ¡c panel:

- Tá»•ng sá»‘ báº£n ghi Gold.
- Sá»‘ user Ä‘ang theo dÃµi.
- PhÃ¢n bá»‘ `Health_Risk_Level`.
- Steps/calories theo thá»i gian.
- BPM trung bÃ¬nh theo user.
- Top user high risk.
- Heatmap activity theo giá»/ngÃ y.

### 20.8. ThÃªm test vÃ  validation

- Unit test cho logic clean BMI/sleep.
- Test schema expected.
- Test producer serialize JSON khÃ´ng cÃ³ NaN.
- Test Gold cÃ³ `activity_score` vÃ  `Health_Risk_Level`.
- Data quality checks:
  - `id` khÃ´ng null.
  - `date` parse Ä‘Æ°á»£c.
  - `steps`, `calories`, `distance` khÃ´ng Ã¢m.

## 21. TÃ³m táº¯t nhanh tá»«ng file chÃ­nh

| File | Vai trÃ² |
| --- | --- |
| `README.md` | HÆ°á»›ng dáº«n báº¯t Ä‘áº§u nhanh vÃ  má»¥c lá»¥c cáº¥u trÃºc dá»± Ã¡n |
| `docker-compose.yml` | Äá»‹nh nghÄ©a Zookeeper, Kafka, Spark, Jupyter, Postgres, Grafana, Airflow |
| `src/config.py` | Cáº¥u hÃ¬nh Ä‘Æ°á»ng dáº«n data, Kafka, topic vÃ  danh sÃ¡ch top users |
| `src/ingestion/kafka_producer.py` | Äá»c CSV, lá»c top users, gá»­i JSON vÃ o Kafka |
| `src/processing/spark_etl.py` | Spark Structured Streaming, xá»­ lÃ½ Bronze/Silver/Gold |
| `src/processing/serving_layer.py` | Äá»c Gold Parquet vÃ  replace báº£ng PostgreSQL |
| `src/ai_model/train_model.py` | Train Random Forest trÃªn Gold, lÆ°u Spark Model |
| `dags/fitbit_pipeline_dag.py` | Airflow DAG khá»Ÿi Ä‘á»™ng producer vÃ  ETL |
| `scripts/1_reset_system.ps1` | Reset data lake, database, cÃ i thÆ° viá»‡n |
| `scripts/2_start_demo.ps1` | Cháº¡y producer, ETL vÃ  serving loop |
| `scripts/3_stop_system.ps1` | Dá»«ng producer/ETL vÃ  kill tiáº¿n trÃ¬nh liÃªn quan |

## 22. Káº¿t luáº­n

Dá»± Ã¡n lÃ  má»™t pipeline Big Data/Healthcare khÃ¡ Ä‘áº§y Ä‘á»§ cho má»¥c tiÃªu Ä‘á»“ Ã¡n: cÃ³ ingestion streaming báº±ng Kafka, processing báº±ng Spark, data lake theo Medallion, serving layer vÃ o PostgreSQL, dashboard báº±ng Grafana, orchestration báº±ng Airflow vÃ  má»™t bÆ°á»›c ML báº±ng Random Forest. Äiá»ƒm máº¡nh lÃ  toÃ n bá»™ há»‡ thá»‘ng cÃ³ thá»ƒ cháº¡y local báº±ng Docker Compose vÃ  cÃ³ script PowerShell Ä‘á»ƒ reset/start/stop demo.

Äiá»ƒm cáº§n nháº¥n máº¡nh khi bÃ¡o cÃ¡o lÃ  `Health_Risk_Level` hiá»‡n táº¡i lÃ  nhÃ£n mÃ´ phá»ng, Ä‘Æ°á»£c táº¡o tá»« `activity_score`, nÃªn khÃ´ng nÃªn trÃ¬nh bÃ y nhÆ° káº¿t luáº­n y khoa tháº­t. Náº¿u trÃ¬nh bÃ y Ä‘Ãºng, Ä‘Ã¢y lÃ  má»™t há»‡ thá»‘ng minh há»a luá»“ng Big Data real-time vÃ  á»©ng dá»¥ng ML/BI trÃªn dá»¯ liá»‡u sá»©c khá»e, ráº¥t phÃ¹ há»£p cho Ä‘á»“ Ã¡n ká»¹ thuáº­t dá»¯ liá»‡u.


