# Káº¿ hoáº¡ch nÃ¢ng cáº¥p Web Demo vÃ  Machine Learning

## 1. Hiá»‡n tráº¡ng web

Streamlit portal hiá»‡n cÃ³ cÃ¡c nhÃ³m chá»©c nÄƒng chÃ­nh:

- Xem thÃ´ng tin dataset Fitbit/SEMA vÃ  preview táº§ng Gold.
- Start/stop/reset pipeline demo.
- Xem tráº¡ng thÃ¡i Kafka, Spark, Bronze/Silver/Gold, PostgreSQL, Grafana.
- Xem log producer, Spark ETL vÃ  serving layer.
- NhÃºng Grafana dashboard.
- Train Random Forest vÃ  xem metrics/model artifact.

CÃ¡c chá»©c nÄƒng nÃ y Ä‘á»§ cho demo pipeline cÆ¡ báº£n, nhÆ°ng chÆ°a Ä‘á»§ máº¡nh Ä‘á»ƒ trÃ¬nh bÃ y nhÆ° má»™t demo nghiÃªn cá»©u hoÃ n chá»‰nh vÃ¬:

- Web chÆ°a tÃ¡ch rÃµ cÃ¡c pháº§n: tá»•ng quan, control, Medallion, traceability, benchmark, ML, so sÃ¡nh model.
- ML má»›i táº­p trung vÃ o Random Forest, chÆ°a cÃ³ baseline vÃ  chÆ°a cÃ³ so sÃ¡nh nhiá»u mÃ´ hÃ¬nh.
- ChÆ°a cÃ³ báº£ng model runs táº­p trung cho cÃ¡c láº§n train.
- Benchmark latency chÆ°a cÃ³ giao diá»‡n Ä‘á»c káº¿t quáº£ rÃµ rÃ ng.
- Traceability metadata hiá»‡n váº«n á»Ÿ má»©c cÆ¡ báº£n vÃ  cáº§n Ä‘Æ°á»£c trÃ¬nh bÃ y dá»… hiá»ƒu hÆ¡n trÃªn web.

## 2. NÃ¢ng cáº¥p sáº½ thá»±c hiá»‡n

- Refactor ML Ä‘á»ƒ há»— trá»£ nhiá»u mÃ´ hÃ¬nh:
  - Spark Logistic Regression
  - Spark One-vs-Rest Logistic Regression
  - Spark Decision Tree
  - Spark Random Forest
  - Spark Multilayer Perceptron
- LÆ°u artifact riÃªng cho tá»«ng model run trong `data/models/<model>/<model_run_id>/spark_model/`.
- Ghi lá»‹ch sá»­ train vÃ o `data/models/model_runs.jsonl`.
- Táº¡o so sÃ¡nh model qua:
  - `data/models/model_comparison.csv`
  - `data/models/model_comparison.json`
  - `docs/report/model_comparison_summary.md`
- ThÃªm benchmark snapshot an toÃ n:
  - `src/benchmark/run_benchmark.py`
  - `data/runs/benchmark_results.csv`
- Má»Ÿ rá»™ng Streamlit portal thÃ nh cÃ¡c trang/tab rÃµ rÃ ng hÆ¡n:
  - Tá»•ng quan há»‡ thá»‘ng
  - Äiá»u khiá»ƒn pipeline
  - Dá»¯ liá»‡u Medallion
  - Dashboard Grafana
  - Traceability
  - Benchmark
  - Machine Learning
  - So sÃ¡nh mÃ´ hÃ¬nh
  - BÃ¡o cÃ¡o & Káº¿t luáº­n demo

## 3. CÃ¡ch kiá»ƒm tra sau nÃ¢ng cáº¥p

Khá»Ÿi Ä‘á»™ng há»‡ thá»‘ng:

```powershell
docker compose up -d
```

Má»Ÿ web:

```text
http://localhost:8501
```

Train toÃ n bá»™ model:

```powershell
.\scripts\5_train_all_models.ps1
```

Cháº¡y benchmark snapshot:

```powershell
.\scripts\4_run_benchmark.ps1
```

Kiá»ƒm tra cÃ¡c file output:

```text
data/models/model_runs.jsonl
data/models/model_comparison.csv
data/models/latest_model_summary.json
data/runs/benchmark_results.csv
docs/report/model_comparison_summary.md
```

## 4. LÆ°u Ã½ diá»…n giáº£i

Táº¥t cáº£ káº¿t quáº£ Machine Learning chá»‰ phá»¥c vá»¥ minh há»a ká»¹ thuáº­t dá»¯ liá»‡u vÃ  pipeline ML trÃªn táº§ng Gold. `Health_Risk_Level` lÃ  nhÃ£n mÃ´ phá»ng, khÃ´ng pháº£i nhÃ£n y khoa tháº­t vÃ  khÃ´ng Ä‘Æ°á»£c dÃ¹ng nhÆ° káº¿t luáº­n cháº©n Ä‘oÃ¡n.



