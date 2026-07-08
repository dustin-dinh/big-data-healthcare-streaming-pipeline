# Model comparison summary

Project da chuyen Machine Learning workflow sang Spark MLlib. Bang ket qua theo chuan ML cu da duoc loai bo khoi file nay de tranh nham lan.

Hay chay lai sau khi tang Gold co du lieu:

```powershell
.\scripts\5_train_all_models.ps1
```

Script se tao lai:

- `data/models/model_runs.jsonl`
- `data/models/model_comparison.csv`
- `data/models/model_comparison_latest.csv`
- `data/models/model_comparison.json`
- `data/models/latest_model_summary.json`
- `docs/report/model_comparison_summary.md`

Model artifact moi duoc luu duoi dang Spark ML directory:

```text
data/models/<model_key>/<model_run_id>/spark_model/
```

