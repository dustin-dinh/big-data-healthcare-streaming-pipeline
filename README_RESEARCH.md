# Big Data Healthcare Research Demo

## 1. Giới thiệu

Dự án mô phỏng một pipeline Big Data gần thời gian thực cho dữ liệu Fitbit/SEMA:

```text
Raw CSV -> Kafka -> Spark Structured Streaming -> Bronze/Silver/Gold
        -> PostgreSQL -> Grafana
        -> Machine Learning model comparison
```

Hệ thống tập trung vào kỹ thuật dữ liệu: ingestion, processing, Medallion data layers, serving, dashboard, traceability metadata, benchmark snapshot và so sánh nhiều mô hình ML. `Health_Risk_Level` là nhãn mô phỏng, không phải nhãn y khoa thật.

## 2. Mở hệ thống

```powershell
docker compose up -d
```

Các URL chính:

| Dịch vụ | URL |
| --- | --- |
| Streamlit | `http://localhost:8501` |
| Grafana | `http://localhost:3000` |
| Airflow | `http://localhost:8081` |
| Spark UI | `http://localhost:8080` |
| Jupyter | `http://localhost:8888` |

## 3. Demo từ Streamlit

Mở:

```text
http://localhost:8501
```

Web hiện có các trang:

- Tổng quan hệ thống
- Điều khiển pipeline
- Dữ liệu Medallion
- Dashboard Grafana
- Traceability
- Benchmark
- Machine Learning
- So sánh mô hình
- Báo cáo & Kết luận demo

## 4. Script quan trọng

Reset dữ liệu demo:

```powershell
.\scripts\1_reset_system.ps1
```

Start pipeline:

```powershell
.\scripts\2_start_demo.ps1
```

Stop pipeline:

```powershell
.\scripts\3_stop_system.ps1
```

Chạy benchmark snapshot:

```powershell
.\scripts\4_run_benchmark.ps1
```

Train tất cả model khả dụng:

```powershell
.\scripts\5_train_all_models.ps1
```

In danh sách URL demo:

```powershell
.\scripts\6_open_demo_urls.ps1
```

## 5. Output quan trọng

| Output | Ý nghĩa |
| --- | --- |
| `data/bronze` | Dữ liệu gần raw sau Kafka/Spark |
| `data/silver` | Dữ liệu đã làm sạch |
| `data/gold` | Dữ liệu phân tích, label mô phỏng, anomaly |
| `data/runs` | Run metadata, event log, benchmark results |
| `data/runs/benchmark_results.csv` | Kết quả benchmark snapshot |
| `data/models/model_runs.jsonl` | Lịch sử train model |
| `data/models/model_comparison.csv` | Bảng so sánh model |
| `data/models/latest_model_summary.json` | Tóm tắt model tốt nhất |

## 6. Kiểm tra nhanh

```powershell
python -m py_compile streamlit_app.py src\ai_model\train_model.py src\ai_model\compare_models.py src\benchmark\run_benchmark.py
python src\ai_model\train_model.py --model random_forest --max-rows 300
python src\ai_model\compare_models.py
python src\benchmark\run_benchmark.py --scenario-name smoke_snapshot --skip-row-count
```

## 7. Giới hạn nghiên cứu

- Đây là hệ thống mô phỏng local, chưa phải production.
- Parquet hiện chưa có transaction log/time travel như Delta Lake.
- Traceability hiện ở mức metadata-based lineage, chưa phải lineage cấp record đầy đủ.
- `Health_Risk_Level` là nhãn mô phỏng, không dùng cho chẩn đoán y khoa.
- Benchmark phản ánh môi trường local và cấu hình máy hiện tại.

