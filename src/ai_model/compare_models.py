"""Create model-comparison artifacts from model_runs.jsonl."""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

if __package__ is None or __package__ == "":
    sys.path.append(str(Path(__file__).resolve().parents[1]))
    from ai_model.utils import latest_model_summary_path, model_dir, model_runs_path, read_jsonl
else:
    from .utils import latest_model_summary_path, model_dir, model_runs_path, read_jsonl


def _metric(row: dict[str, Any], key: str) -> float | None:
    value = row.get(key)
    return float(value) if isinstance(value, (int, float)) else None


def comparison_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    records = []
    for row in rows:
        records.append(
            {
                "model_run_id": row.get("model_run_id", ""),
                "pipeline_run_id": row.get("pipeline_run_id", ""),
                "model_name": row.get("model_name", row.get("model_key", "")),
                "model_key": row.get("model_key", ""),
                "library": row.get("library", "Spark MLlib"),
                "created_at": row.get("created_at", ""),
                "accuracy": _metric(row, "accuracy"),
                "macro_precision": _metric(row, "macro_precision"),
                "macro_recall": _metric(row, "macro_recall"),
                "macro_f1": _metric(row, "macro_f1"),
                "weighted_f1": _metric(row, "weighted_f1"),
                "train_records": row.get("train_records", 0),
                "test_records": row.get("test_records", 0),
                "feature_count": row.get("feature_count", len(row.get("features", []))),
                "training_time_seconds": _metric(row, "training_time_seconds"),
                "model_path": row.get("model_path", ""),
                "metrics_path": row.get("metrics_path", ""),
            }
        )
    frame = pd.DataFrame(records)
    if not frame.empty:
        frame = frame.sort_values("created_at", ascending=False)
    return frame


def latest_per_model(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty or "model_key" not in frame.columns:
        return frame
    return frame.sort_values("created_at", ascending=False).drop_duplicates("model_key", keep="first")


def write_summary(frame: pd.DataFrame, latest: pd.DataFrame) -> Path:
    output_path = Path(__file__).resolve().parents[2] / "docs" / "report" / "model_comparison_summary.md"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if latest.empty:
        content = """# Model comparison summary

ChÆ°a cÃ³ model run nÃ o Ä‘á»ƒ so sÃ¡nh. HÃ£y cháº¡y `python src/ai_model/train_model.py --model all` sau khi táº§ng Gold cÃ³ dá»¯ liá»‡u.
"""
        output_path.write_text(content, encoding="utf-8")
        return output_path

    best_acc = latest.sort_values("accuracy", ascending=False).iloc[0]
    best_f1 = latest.sort_values("macro_f1", ascending=False).iloc[0]
    table_frame = latest[
        [
            "model_name",
            "library",
            "accuracy",
            "macro_precision",
            "macro_recall",
            "macro_f1",
            "train_records",
            "test_records",
        ]
    ]
    headers = list(table_frame.columns)
    rows = table_frame.to_dict(orient="records")
    table_lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for row in rows:
        cells = []
        for header in headers:
            value = row.get(header, "")
            if isinstance(value, float):
                value = f"{value:.4f}"
            cells.append(str(value))
        table_lines.append("| " + " | ".join(cells) + " |")
    table = "\n".join(table_lines)

    content = f"""# Model comparison summary

## Báº£ng so sÃ¡nh model má»›i nháº¥t

{table}

## Nháº­n xÃ©t

- Model tá»‘t nháº¥t theo accuracy: `{best_acc['model_name']}` vá»›i accuracy `{best_acc['accuracy']:.4f}`.
- Model tá»‘t nháº¥t theo macro F1: `{best_f1['model_name']}` vá»›i macro F1 `{best_f1['macro_f1']:.4f}`.
- Cac model trong bang duoc train bang Spark MLlib. Neu accuracy hoac macro F1 thap, feature hoac nhan mo phong can duoc cai thien.
- Káº¿t quáº£ chá»‰ dÃ¹ng Ä‘á»ƒ minh há»a ká»¹ thuáº­t dá»¯ liá»‡u vÃ  Machine Learning trÃªn táº§ng Gold, khÃ´ng pháº£i cháº©n Ä‘oÃ¡n y khoa.
"""
    output_path.write_text(content, encoding="utf-8")
    return output_path


def write_latest_model_summary(frame: pd.DataFrame, latest: pd.DataFrame) -> None:
    if latest.empty:
        payload = {
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "model_count": int(len(frame)),
            "latest_per_model_count": 0,
            "note": "No latest model comparison rows available.",
        }
    else:
        best_accuracy = latest.sort_values("accuracy", ascending=False).iloc[0].to_dict()
        best_macro_f1 = latest.sort_values("macro_f1", ascending=False).iloc[0].to_dict()
        payload = {
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "model_count": int(len(frame)),
            "latest_per_model_count": int(len(latest)),
            "best_accuracy": {
                "model_run_id": best_accuracy.get("model_run_id"),
                "model_name": best_accuracy.get("model_name"),
                "accuracy": best_accuracy.get("accuracy"),
                "model_path": best_accuracy.get("model_path"),
            },
            "best_macro_f1": {
                "model_run_id": best_macro_f1.get("model_run_id"),
                "model_name": best_macro_f1.get("model_name"),
                "macro_f1": best_macro_f1.get("macro_f1"),
                "model_path": best_macro_f1.get("model_path"),
            },
        }
    latest_model_summary_path().write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


def main() -> int:
    rows = read_jsonl(model_runs_path())
    output_dir = model_dir()
    output_dir.mkdir(parents=True, exist_ok=True)

    frame = comparison_frame(rows)
    latest = latest_per_model(frame)

    csv_path = output_dir / "model_comparison.csv"
    json_path = output_dir / "model_comparison.json"
    latest_csv_path = output_dir / "model_comparison_latest.csv"

    frame.to_csv(csv_path, index=False)
    latest.to_csv(latest_csv_path, index=False)
    json_path.write_text(
        json.dumps(
            {
                "all_runs": frame.to_dict(orient="records"),
                "latest_per_model": latest.to_dict(orient="records"),
            },
            ensure_ascii=False,
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )
    summary_path = write_summary(frame, latest)
    write_latest_model_summary(frame, latest)

    print(f"Wrote comparison CSV: {csv_path}")
    print(f"Wrote latest comparison CSV: {latest_csv_path}")
    print(f"Wrote comparison JSON: {json_path}")
    print(f"Wrote summary: {summary_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
