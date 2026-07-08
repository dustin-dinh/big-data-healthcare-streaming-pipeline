# HÆ°á»›ng dáº«n chuáº©n bá»‹ hÃ¬nh cho bÃ¡o cÃ¡o Ä‘á»“ Ã¡n

ThÃ´ng tin tÃ¡c giáº£ bÃ¡o cÃ¡o: Äinh Nháº­t LuÃ¢n - MSSV 23520894. ToÃ n bá»™ há»‡ thá»‘ng, triá»ƒn khai, kiá»ƒm thá»­ vÃ  viáº¿t bÃ¡o cÃ¡o Ä‘Æ°á»£c ghi nháº­n lÃ  do Äinh Nháº­t LuÃ¢n thá»±c hiá»‡n 100%.

File `drafts/DoAn_with_figures.docx` Ä‘Ã£ Ä‘Æ°á»£c chÃ¨n sáºµn vá»‹ trÃ­ cÃ¡c hÃ¬nh theo dáº¡ng:

```text
[Vá»‹ trÃ­ chÃ¨n hÃ¬nh minh há»a]
HÃ¬nh x. TÃªn hÃ¬nh.
```

Khi hoÃ n thiá»‡n báº£n cuá»‘i, cÃ³ thá»ƒ thay dÃ²ng `[Vá»‹ trÃ­ chÃ¨n hÃ¬nh minh há»a]` báº±ng áº£nh tháº­t, giá»¯ nguyÃªn caption phÃ­a dÆ°á»›i.

## HÃ¬nh 1. Kiáº¿n trÃºc tá»•ng quan Big Data Healthcare Pipeline

NÃªn Ä‘áº·t á»Ÿ má»¥c `1.6. Tá»•ng quan giáº£i phÃ¡p Ä‘á» xuáº¥t`.

HÃ¬nh cáº§n thá»ƒ hiá»‡n toÃ n bá»™ luá»“ng chÃ­nh cá»§a há»‡ thá»‘ng tá»« file CSV Ä‘áº¿n Grafana/ML.

```mermaid
flowchart LR
    A[CSV raw<br/>hourly_fitbit_sema_df_unprocessed.csv] --> B[Kafka Producer<br/>Python]
    B --> C[Kafka topic<br/>fitbit_hourly_raw]
    C --> D[Spark Structured Streaming]
    D --> E[Bronze Parquet<br/>raw parsed data]
    E --> F[Silver Parquet<br/>cleaned data]
    F --> G[Gold Parquet<br/>features, labels, anomalies]
    G --> H[PostgreSQL<br/>gold_health_data]
    H --> I[Grafana Dashboard]
    G --> J[Random Forest Model]
    J --> K[Metrics JSON / Spark Model]
    L[Airflow DAG] -.orchestrates.-> B
    L -.orchestrates.-> D
```

## HÃ¬nh 2. MÃ´ hÃ¬nh Medallion Lakehouse gá»“m Bronze, Silver vÃ  Gold

NÃªn Ä‘áº·t á»Ÿ má»¥c `2.5. MÃ´ hÃ¬nh Medallion Lakehouse`.

HÃ¬nh cáº§n thá»ƒ hiá»‡n Ã½ nghÄ©a tá»«ng táº§ng dá»¯ liá»‡u.

```mermaid
flowchart TB
    A[Kafka stream / Raw JSON] --> B[Bronze Layer<br/>LÆ°u dá»¯ liá»‡u gáº§n raw<br/>Append Parquet]
    B --> C[Silver Layer<br/>Drop cá»™t rÃ¡c<br/>Chuáº©n hÃ³a schema<br/>Xá»­ lÃ½ missing values]
    C --> D[Gold Layer<br/>activity_score<br/>Health_Risk_Level<br/>anomaly z-score/level]
    D --> E[Dashboard]
    D --> F[Machine Learning]
    D --> G[Serving PostgreSQL]
```

## HÃ¬nh 3. Tá»•ng quan dataset Fitbit/SEMA vÃ  nhÃ³m dá»¯ liá»‡u Ä‘áº§u vÃ o

NÃªn Ä‘áº·t á»Ÿ má»¥c `3.2. KÃ­ch thÆ°á»›c vÃ  pháº¡m vi dá»¯ liá»‡u`.

HÃ¬nh nÃ y cÃ³ thá»ƒ lÃ  infographic hoáº·c sÆ¡ Ä‘á»“ nhÃ³m cá»™t. Cáº§n cÃ³:

- TÃªn file: `hourly_fitbit_sema_df_unprocessed.csv`.
- Dung lÆ°á»£ng khoáº£ng `21.1 MB`.
- `159,508` records.
- `71` users.
- Thá»i gian tá»« `2021-04-08` Ä‘áº¿n `2022-01-22`.
- CÃ¡c nhÃ³m dá»¯ liá»‡u: thá»i gian, váº­n Ä‘á»™ng, sinh lÃ½, cáº£m xÃºc, ngá»¯ cáº£nh.

```mermaid
mindmap
  root((Fitbit/SEMA Dataset))
    Thá»i gian
      date
      hour
    Váº­n Ä‘á»™ng
      steps
      calories
      distance
      activityType
    Sinh lÃ½
      bpm
      temperature
      BMI
    Cáº£m xÃºc
      HAPPY
      SAD
      ALERT
      TIRED
    Ngá»¯ cáº£nh
      HOME
      GYM
      OUTDOORS
      WORK_SCHOOL
      TRANSIT
```

## HÃ¬nh 4. Quy trÃ¬nh xá»­ lÃ½ cháº¥t lÆ°á»£ng dá»¯ liá»‡u vÃ  chuáº©n hÃ³a schema

NÃªn Ä‘áº·t á»Ÿ má»¥c `3.5. CÃ¡c váº¥n Ä‘á» cháº¥t lÆ°á»£ng dá»¯ liá»‡u`.

HÃ¬nh cáº§n mÃ´ táº£ cÃ¡c váº¥n Ä‘á» dá»¯ liá»‡u raw vÃ  cÃ¡ch xá»­ lÃ½ á»Ÿ táº§ng Silver.

```mermaid
flowchart LR
    A[Raw data] --> B{Kiá»ƒm tra cháº¥t lÆ°á»£ng}
    B --> C[Drop cá»™t index thá»«a<br/>H1, _c0, Unnamed: 0]
    B --> D[Drop cá»™t rá»—ng/Ã­t dÃ¹ng<br/>badgeType, scl_avg, spo2...]
    B --> E[Chuáº©n hÃ³a tÃªn cá»™t<br/>bmi -> BMI<br/>TENSE/ANXIOUS -> TENSE_ANXIOUS]
    B --> F[Xá»­ lÃ½ null<br/>váº­n Ä‘á»™ng fill 0<br/>sinh lÃ½ median theo user]
    C --> G[Silver clean data]
    D --> G
    E --> G
    F --> G
```

## HÃ¬nh 5. Luá»“ng xá»­ lÃ½ dá»¯ liá»‡u end-to-end cá»§a há»‡ thá»‘ng

NÃªn Ä‘áº·t á»Ÿ má»¥c `4.1. Kiáº¿n trÃºc tá»•ng thá»ƒ cá»§a há»‡ thá»‘ng`.

HÃ¬nh nÃ y nÃªn giá»‘ng sÆ¡ Ä‘á»“ luá»“ng váº­n hÃ nh thá»±c táº¿, nháº¥n máº¡nh thá»© tá»± cháº¡y.

```mermaid
sequenceDiagram
    participant CSV as CSV Raw
    participant Producer as Kafka Producer
    participant Kafka as Kafka Topic
    participant Spark as Spark Streaming
    participant Lake as Bronze/Silver/Gold
    participant PG as PostgreSQL
    participant Grafana as Grafana

    CSV->>Producer: Äá»c vÃ  lá»c TOP_7_USERS
    Producer->>Kafka: Gá»­i JSON theo date-hour-user
    Kafka->>Spark: Spark Ä‘á»c stream
    Spark->>Lake: Ghi Bronze, Silver, Gold
    Lake->>PG: Serving layer ghi gold_health_data
    PG->>Grafana: Query dashboard
```

## HÃ¬nh 6. Thiáº¿t káº¿ Kafka Producer vÃ  topic fitbit_hourly_raw

NÃªn Ä‘áº·t á»Ÿ má»¥c `4.4. Thiáº¿t káº¿ message streaming qua Kafka`.

HÃ¬nh cáº§n thá»ƒ hiá»‡n producer Ä‘á»c CSV, lá»c user, sort theo thá»i gian, convert JSON vÃ  gá»­i Kafka.

```mermaid
flowchart LR
    A[CSV raw] --> B[Read báº±ng Pandas]
    B --> C[Lá»c TOP_7_USERS]
    C --> D[Sáº¯p xáº¿p<br/>date -> hour -> user_order]
    D --> E[Convert row to JSON<br/>NaN -> None]
    E --> F[Kafka Producer send]
    F --> G[(Kafka topic<br/>fitbit_hourly_raw)]
```

## HÃ¬nh 7. Quy trÃ¬nh Spark Structured Streaming ETL theo micro-batch

NÃªn Ä‘áº·t á»Ÿ má»¥c `4.5. Thiáº¿t káº¿ Spark Structured Streaming ETL`.

HÃ¬nh cáº§n cÃ³ `foreachBatch`, parse JSON, checkpoint vÃ  ba táº§ng dá»¯ liá»‡u.

```mermaid
flowchart TB
    A[Kafka source] --> B[Spark readStream]
    B --> C[Parse value báº±ng from_json]
    C --> D[foreachBatch<br/>process_micro_batch]
    D --> E[Write Bronze Parquet]
    D --> F[Clean + normalize<br/>Write Silver Parquet]
    D --> G[Feature engineering<br/>Write Gold Parquet]
    B -.offset/state.-> H[/Checkpoint<br/>/data/checkpoints/etl/]
```

## HÃ¬nh 8. Kiáº¿n trÃºc Docker Compose vÃ  cÃ¡c service triá»ƒn khai

NÃªn Ä‘áº·t á»Ÿ má»¥c `4.10. MÃ´i trÆ°á»ng triá»ƒn khai báº±ng Docker Compose`.

HÃ¬nh nÃªn thá»ƒ hiá»‡n cÃ¡c container vÃ  port. CÃ³ thá»ƒ váº½ báº±ng Mermaid hoáº·c dÃ¹ng screenshot `docker ps`.

```mermaid
flowchart TB
    subgraph DockerCompose[Docker Compose Local Environment]
        Z[Zookeeper<br/>2181]
        K[Kafka<br/>9092 / 29092]
        SM[Spark Master<br/>8080 / 7077]
        SW[Spark Worker]
        J[Jupyter<br/>8888]
        PG[PostgreSQL<br/>5432]
        G[Grafana<br/>3000]
        AF[Airflow<br/>8081]
    end
    Z --> K
    K --> SM
    SM --> SW
    J --> K
    SM --> PG
    PG --> G
```

## HÃ¬nh 9. Grafana dashboard trá»±c quan hÃ³a dá»¯ liá»‡u Gold

NÃªn Ä‘áº·t á»Ÿ má»¥c `5.8. Triá»ƒn khai Grafana Dashboard` hoáº·c `7.4. Káº¿t quáº£ dashboard Grafana`.

ÄÃ¢y nÃªn lÃ  screenshot thá»±c táº¿. áº¢nh cáº§n cÃ³ cÃ¡c panel:

- Tá»•ng sá»‘ record.
- Sá»‘ user.
- PhÃ¢n bá»‘ `Health_Risk_Level`.
- Xu hÆ°á»›ng `steps`, `calories`, `bpm`.
- Activity score theo user hoáº·c theo thá»i gian.
- Anomaly level náº¿u dashboard Ä‘Ã£ cáº¥u hÃ¬nh.

## HÃ¬nh 10. Quy trÃ¬nh huáº¥n luyá»‡n vÃ  Ä‘Ã¡nh giÃ¡ mÃ´ hÃ¬nh Random Forest

NÃªn Ä‘áº·t á»Ÿ má»¥c `6.6. Quy trÃ¬nh huáº¥n luyá»‡n mÃ´ hÃ¬nh`.

```mermaid
flowchart LR
    A[Gold Parquet] --> B[Read báº±ng pandas]
    B --> C[Fill null báº±ng 0]
    C --> D[Chá»n feature<br/>bpm, distance, HAPPY, SAD, ALERT]
    D --> E[Target<br/>Health_Risk_Level]
    E --> F[Walk-forward time split]
    F --> G[Train Spark RandomForestClassifier]
    G --> H[Predict test set]
    H --> I[Accuracy + classification report]
    H --> J[Feature importance]
    I --> K[Save metrics JSON]
    J --> K
    G --> L[Save Spark Model]
```

## Gá»£i Ã½ Æ°u tiÃªn khi khÃ´ng Ä‘á»§ thá»i gian

Náº¿u khÃ´ng ká»‹p chuáº©n bá»‹ Ä‘á»§ 10 hÃ¬nh, nÃªn Æ°u tiÃªn 5 hÃ¬nh quan trá»ng nháº¥t:

1. HÃ¬nh 1 - Kiáº¿n trÃºc tá»•ng quan pipeline.
2. HÃ¬nh 5 - Luá»“ng xá»­ lÃ½ end-to-end.
3. HÃ¬nh 7 - Spark Structured Streaming ETL.
4. HÃ¬nh 9 - Screenshot Grafana Dashboard.
5. HÃ¬nh 10 - Quy trÃ¬nh Random Forest.

CÃ¡c hÃ¬nh cÃ²n láº¡i cÃ³ thá»ƒ váº½ báº±ng Mermaid vÃ  xuáº¥t PNG/SVG tá»« Mermaid Live Editor hoáº·c extension trong VS Code.


