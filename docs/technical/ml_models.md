# Cac mo hinh Machine Learning trong he thong

## 1. Chuan hien tai

Module Machine Learning hien da duoc chuyen sang **Spark MLlib**. Pipeline train model doc truc tiep tang Gold bang Spark DataFrame, tao vector feature bang `VectorAssembler`, train estimator trong `pyspark.ml`, danh gia bang Spark predictions va luu model artifact bang Spark ML persistence.

Project hien chi dung Spark MLlib va Spark ML persistence cho model artifact moi.

## 2. Danh sach model Spark MLlib

| Model key | Model |
| --- | --- |
| `logistic_regression` | Spark Logistic Regression |
| `one_vs_rest_logistic` | Spark One-vs-Rest Logistic Regression |
| `decision_tree` | Spark Decision Tree |
| `random_forest` | Spark Random Forest |
| `multilayer_perceptron` | Spark Multilayer Perceptron |

## 3. Input va preprocessing

Input cua ML workflow la tang:

```text
data/gold
```

Script train:

```text
src/ai_model/train_model.py
```

Quy trinh:

1. Doc Gold Parquet bang Spark.
2. Cast `Health_Risk_Level` thanh cot `label`.
3. Loai bo cac cot khong nen dua vao model nhu `id`, `date`, `hour`, target va cac cot risk/anomaly trung gian.
4. Chon cac cot numeric co du lieu hop le va co hon mot gia tri phan biet.
5. Fill missing value bang median xap xi tu Spark `approxQuantile`.
6. Tao vector `features` bang `VectorAssembler`.
7. Chia train/test theo walk-forward time split neu co `date`; fallback sang `randomSplit`.

## 4. Metrics duoc luu

Moi model run luu:

- accuracy
- macro precision
- macro recall
- macro F1
- weighted precision
- weighted recall
- weighted F1
- classification report
- confusion matrix
- feature importance neu model ho tro
- thoi gian train
- feature list thuc te
- target distribution
- duong dan Spark model artifact
- training data version neu co metadata

## 5. Output

Moi lan train tao thu muc:

```text
data/models/<model_key>/<model_run_id>/
```

Trong do co:

- `spark_model/`
- `metrics.json`
- `classification_report.json`
- `confusion_matrix.csv`
- `feature_list.json`
- `feature_importance.csv` neu model ho tro

Lich su train duoc append vao:

```text
data/models/model_runs.jsonl
```

Bang so sanh model duoc tao tai:

```text
data/models/model_comparison.csv
data/models/model_comparison_latest.csv
data/models/model_comparison.json
data/models/latest_model_summary.json
```

## 6. Cach chay

Train Spark Random Forest:

```powershell
docker exec -u root dll-jupyter python /home/jovyan/work/src/ai_model/train_model.py --model random_forest
```

Train tat ca model Spark MLlib:

```powershell
docker exec -u root dll-jupyter python /home/jovyan/work/src/ai_model/train_model.py --model all
docker exec -u root dll-jupyter python /home/jovyan/work/src/ai_model/compare_models.py
```

Hoac dung script:

```powershell
.\scripts\5_train_all_models.ps1
```

## 7. Cach dien giai an toan

`Health_Risk_Level` la nhan mo phong de minh hoa pipeline ML, khong phai ground truth y khoa. Vi vay:

- Khong noi model du doan benh.
- Khong noi accuracy la do chinh xac chan doan.
- Chi noi model phan loai nhan mo phong tren tang Gold.
- Neu metric thap, nen giai thich day la gioi han cua feature va nhan mo phong, khong phai loi cua pipeline Big Data.

