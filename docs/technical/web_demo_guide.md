# HÆ°á»›ng dáº«n demo web

## 1. Má»Ÿ web

Khá»Ÿi Ä‘á»™ng container:

```powershell
docker compose up -d
```

Má»Ÿ Streamlit:

```text
http://localhost:8501
```

CÃ¡c link phá»¥:

| Dá»‹ch vá»¥ | URL |
| --- | --- |
| Grafana | `http://localhost:3000` |
| Airflow | `http://localhost:8081` |
| Spark UI | `http://localhost:8080` |
| Jupyter | `http://localhost:8888` |

## 2. Ká»‹ch báº£n demo Ä‘á» xuáº¥t

1. Má»Ÿ trang Tá»•ng quan há»‡ thá»‘ng Ä‘á»ƒ giá»›i thiá»‡u kiáº¿n trÃºc.
2. Chuyá»ƒn sang Äiá»u khiá»ƒn pipeline vÃ  reset dá»¯ liá»‡u náº¿u cáº§n.
3. Start demo pipeline.
4. Kiá»ƒm tra Bronze/Silver/Gold trong trang Dá»¯ liá»‡u Medallion.
5. Má»Ÿ Dashboard Grafana Ä‘á»ƒ xem trá»±c quan hÃ³a.
6. Má»Ÿ Traceability Ä‘á»ƒ xem run metadata, log vÃ  model runs.
7. Cháº¡y hoáº·c xem Benchmark.
8. Train all models trong Machine Learning.
9. Xem So sÃ¡nh mÃ´ hÃ¬nh Ä‘á»ƒ trÃ¬nh bÃ y model tá»‘t nháº¥t.
10. Äá»c pháº§n BÃ¡o cÃ¡o & Káº¿t luáº­n demo.

## 3. Lá»—i thÆ°á»ng gáº·p

- ChÆ°a cÃ³ Gold data: cháº¡y Start Demo trÆ°á»›c, hoáº·c kiá»ƒm tra Kafka/Spark Ä‘ang cháº¡y.
- Grafana iframe khÃ´ng hiá»‡n: má»Ÿ trá»±c tiáº¿p `http://localhost:3000`.
- Benchmark chÆ°a cÃ³ dá»¯ liá»‡u: cháº¡y `.\scripts\4_run_benchmark.ps1` sau khi pipeline sinh Gold.
- Spark MLlib model unavailable: Ä‘Ã¢y lÃ  optional dependency; cÃ¡c model Spark MLlib váº«n cháº¡y bÃ¬nh thÆ°á»ng.
- Model training lá»—i thiáº¿u target: kiá»ƒm tra táº§ng Gold cÃ³ cá»™t `Health_Risk_Level`.


