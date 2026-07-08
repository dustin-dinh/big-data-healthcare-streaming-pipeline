"""Train Spark MLlib models on the Gold layer.

The models in this file are technical demonstrations for a data-engineering
pipeline. Health_Risk_Level is a simulated label, not a clinical target.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

if __package__ is None or __package__ == "":
    sys.path.append(str(Path(__file__).resolve().parents[1]))
    from ai_model.model_registry import MODEL_REGISTRY, available_model_keys, get_model_spec
    from ai_model.utils import (
        LABEL_COL,
        RISK_LABELS,
        TARGET,
        append_jsonl,
        gold_data_path,
        latest_gold_data_version,
        latest_model_summary_path,
        load_gold_data,
        model_dir,
        model_runs_path,
        prepare_model_frame,
        read_current_run_id,
        read_jsonl,
        spark_session,
        split_train_test,
        target_distribution,
        write_json,
    )
else:
    from .model_registry import MODEL_REGISTRY, available_model_keys, get_model_spec
    from .utils import (
        LABEL_COL,
        RISK_LABELS,
        TARGET,
        append_jsonl,
        gold_data_path,
        latest_gold_data_version,
        latest_model_summary_path,
        load_gold_data,
        model_dir,
        model_runs_path,
        prepare_model_frame,
        read_current_run_id,
        read_jsonl,
        spark_session,
        split_train_test,
        target_distribution,
        write_json,
    )


LEGACY_METRICS_PATH = model_dir() / "health_risk_rf_metrics.json"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train healthcare demo Spark MLlib models.")
    parser.add_argument(
        "--model",
        default="random_forest",
        help="Model key to train, or 'all'.",
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="Pipeline run id to link with this model run. Defaults to current_run_id.txt/latest run.",
    )
    parser.add_argument(
        "--output-dir",
        default="",
        help="Optional model output directory. Defaults to data/models.",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=0,
        help="Optional row cap for quick demo training.",
    )
    return parser.parse_args()


def model_run_id(model_key: str) -> str:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return f"MODEL_{model_key}_{stamp}"


def evaluator(metric_name: str) -> MulticlassClassificationEvaluator:
    return MulticlassClassificationEvaluator(
        labelCol=LABEL_COL,
        predictionCol="prediction",
        metricName=metric_name,
    )


def confusion_matrix_rows(predictions: DataFrame) -> tuple[list[list[int]], dict[int, dict[str, Any]]]:
    rows = (
        predictions.select(F.col(LABEL_COL).cast("int").alias("label"), F.col("prediction").cast("int").alias("prediction"))
        .groupBy("label", "prediction")
        .count()
        .collect()
    )
    counts = {(int(row["label"]), int(row["prediction"])): int(row["count"]) for row in rows}
    labels = [0, 1, 2]
    matrix = [[counts.get((label, prediction), 0) for prediction in labels] for label in labels]

    report: dict[int, dict[str, Any]] = {}
    total = sum(sum(row) for row in matrix)
    for label in labels:
        tp = counts.get((label, label), 0)
        fp = sum(counts.get((other, label), 0) for other in labels if other != label)
        fn = sum(counts.get((label, other), 0) for other in labels if other != label)
        support = sum(counts.get((label, prediction), 0) for prediction in labels)
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        report[label] = {
            "precision": precision,
            "recall": recall,
            "f1-score": f1,
            "support": support,
        }
    report[-1] = {"support": total}
    return matrix, report


def macro_metric(report: dict[int, dict[str, Any]], key: str) -> float:
    values = [report[label][key] for label in [0, 1, 2]]
    return float(sum(values) / len(values)) if values else 0.0


def weighted_f1_from_report(report: dict[int, dict[str, Any]]) -> float:
    total = float(report.get(-1, {}).get("support", 0) or 0)
    if total <= 0:
        return 0.0
    return float(sum(report[label]["f1-score"] * report[label]["support"] for label in [0, 1, 2]) / total)


def named_classification_report(report: dict[int, dict[str, Any]]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for label, name in enumerate(RISK_LABELS):
        payload[name] = report[label]
    payload["macro avg"] = {
        "precision": macro_metric(report, "precision"),
        "recall": macro_metric(report, "recall"),
        "f1-score": macro_metric(report, "f1-score"),
        "support": report.get(-1, {}).get("support", 0),
    }
    payload["weighted avg"] = {
        "f1-score": weighted_f1_from_report(report),
        "support": report.get(-1, {}).get("support", 0),
    }
    return payload


def vector_to_importance_rows(values: Any, features: list[str]) -> list[dict[str, Any]]:
    if values is None:
        return []
    if hasattr(values, "toArray"):
        raw_values = values.toArray()
    else:
        raw_values = values
    rows = [
        {"Feature": feature.replace("feature_", "", 1), "Importance": float(value)}
        for feature, value in zip(features, raw_values)
    ]
    return sorted(rows, key=lambda row: abs(row["Importance"]), reverse=True)


def extract_feature_importance(model: object, features: list[str]) -> list[dict[str, Any]]:
    if hasattr(model, "featureImportances"):
        return vector_to_importance_rows(getattr(model, "featureImportances"), features)
    if hasattr(model, "coefficientMatrix"):
        matrix = getattr(model, "coefficientMatrix")
        try:
            values = abs(matrix.toArray()).mean(axis=0)
            return vector_to_importance_rows(values, features)
        except Exception:
            return []
    return []


def save_text_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def train_single_model(
    model_key: str,
    prepared_df: DataFrame,
    features: list[str],
    run_id: str,
    output_root: Path,
    target_dist: dict[str, int],
    class_count: int,
) -> dict[str, Any]:
    spec = get_model_spec(model_key)
    train_df, test_df, split_strategy = split_train_test(prepared_df)
    train_records = train_df.count()
    test_records = test_df.count()
    if train_records == 0 or test_records == 0:
        raise ValueError("Train/test split produced an empty DataFrame.")

    estimator = spec.factory(len(features), class_count)
    run_identifier = model_run_id(model_key)
    artifact_dir = output_root / model_key / run_identifier
    artifact_dir.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    model = estimator.fit(train_df)
    training_time = time.perf_counter() - started

    predictions = model.transform(test_df).cache()
    accuracy = evaluator("accuracy").evaluate(predictions)
    spark_weighted_precision = evaluator("weightedPrecision").evaluate(predictions)
    spark_weighted_recall = evaluator("weightedRecall").evaluate(predictions)
    spark_f1 = evaluator("f1").evaluate(predictions)
    matrix, report_by_label = confusion_matrix_rows(predictions)

    macro_precision = macro_metric(report_by_label, "precision")
    macro_recall = macro_metric(report_by_label, "recall")
    macro_f1 = macro_metric(report_by_label, "f1-score")
    weighted_f1 = weighted_f1_from_report(report_by_label) or float(spark_f1)
    report = named_classification_report(report_by_label)
    importance = extract_feature_importance(model, features)

    model_path = artifact_dir / "spark_model"
    metrics_path = artifact_dir / "metrics.json"
    report_path = artifact_dir / "classification_report.json"
    matrix_path = artifact_dir / "confusion_matrix.csv"
    feature_list_path = artifact_dir / "feature_list.json"
    importance_path = artifact_dir / "feature_importance.csv"

    model.write().overwrite().save(str(model_path))
    pd.DataFrame(matrix, index=RISK_LABELS, columns=RISK_LABELS).to_csv(matrix_path)
    save_text_json(feature_list_path, [feature.replace("feature_", "", 1) for feature in features])
    save_text_json(report_path, report)
    if importance:
        pd.DataFrame(importance).to_csv(importance_path, index=False)

    metrics = {
        "model_run_id": run_identifier,
        "pipeline_run_id": run_id,
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "library": "Spark MLlib",
        "model_name": spec.display_name,
        "model_key": model_key,
        "model_type": type(model).__name__,
        "target_column": TARGET,
        "label_column": LABEL_COL,
        "features": [feature.replace("feature_", "", 1) for feature in features],
        "feature_count": len(features),
        "split_strategy": split_strategy,
        "train_records": int(train_records),
        "test_records": int(test_records),
        "accuracy": float(accuracy),
        "macro_precision": float(macro_precision),
        "macro_recall": float(macro_recall),
        "macro_f1": float(macro_f1),
        "weighted_precision": float(spark_weighted_precision),
        "weighted_recall": float(spark_weighted_recall),
        "weighted_f1": float(weighted_f1),
        "classification_report": report,
        "confusion_matrix": matrix,
        "feature_importance": importance,
        "model_path": str(model_path),
        "metrics_path": str(metrics_path),
        "classification_report_path": str(report_path),
        "confusion_matrix_path": str(matrix_path),
        "feature_importance_path": str(importance_path) if importance else "",
        "feature_list_path": str(feature_list_path),
        "training_data_path": str(gold_data_path()),
        "training_data_version": latest_gold_data_version(),
        "target_distribution": target_dist,
        "training_time_seconds": float(training_time),
        "notes": (
            "Health_Risk_Level is a simulated technical label for data-engineering "
            "and Spark MLlib demonstration. It is not a medical diagnosis."
        ),
        "warning": (
            "Health_Risk_Level là nhãn mô phỏng phục vụ nghiên cứu kỹ thuật dữ liệu, "
            "không phải nhãn y khoa thật."
        ),
    }
    write_json(metrics_path, metrics)
    append_jsonl(model_runs_path(), metrics)

    if model_key == "random_forest":
        write_json(LEGACY_METRICS_PATH, metrics)

    predictions.unpersist()
    print(
        f"Trained {spec.display_name}: "
        f"accuracy={accuracy:.4f}, macro_f1={macro_f1:.4f}, artifact={artifact_dir}"
    )
    return metrics


def update_latest_summary() -> dict[str, Any]:
    rows = read_jsonl(model_runs_path())
    if not rows:
        summary = {"model_count": 0, "note": "No model runs found."}
        write_json(latest_model_summary_path(), summary)
        return summary

    latest_rows = sorted(rows, key=lambda row: row.get("created_at", ""), reverse=True)
    best_accuracy = max(rows, key=lambda row: row.get("accuracy", -1))
    best_macro_f1 = max(rows, key=lambda row: row.get("macro_f1", -1))
    summary = {
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "library": "Spark MLlib",
        "model_count": len(rows),
        "latest_model_run": latest_rows[0],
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
    write_json(latest_model_summary_path(), summary)
    return summary


def selected_model_keys(model_arg: str) -> list[str]:
    if model_arg == "all":
        return available_model_keys()
    requested = [item.strip() for item in model_arg.split(",") if item.strip()]
    for key in requested:
        get_model_spec(key)
    return requested


def train_and_evaluate() -> int:
    args = parse_args()
    output_root = Path(args.output_dir) if args.output_dir else model_dir()
    output_root.mkdir(parents=True, exist_ok=True)
    run_id = args.run_id or read_current_run_id()

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Reading Gold data with Spark from: {gold_data_path()}")
    try:
        raw_df = load_gold_data(spark, max_rows=args.max_rows or None)
        prepared_df, features = prepare_model_frame(raw_df)
    except Exception as exc:
        print(f"ERROR: {exc}")
        spark.stop()
        return 1

    label_stats = prepared_df.select(
        F.countDistinct(LABEL_COL).alias("distinct_labels"),
        F.max(LABEL_COL).alias("max_label"),
    ).first()
    distinct_labels = int(label_stats["distinct_labels"] or 0)
    class_count = int(label_stats["max_label"] or 0) + 1
    if distinct_labels < 2:
        print("ERROR: Target has fewer than two classes after cleaning; model training is not valid.")
        spark.stop()
        return 1

    target_dist = target_distribution(prepared_df)
    print(f"Gold records: {prepared_df.count()}")
    print(f"Target distribution: {target_dist}")
    print(f"Features ({len(features)}): {[feature.replace('feature_', '', 1) for feature in features]}")

    requested_keys = selected_model_keys(args.model)
    trained: list[dict[str, Any]] = []
    for key in requested_keys:
        try:
            metrics = train_single_model(key, prepared_df, features, run_id, output_root, target_dist, int(class_count))
            trained.append(metrics)
        except Exception as exc:
            print(f"ERROR training {key}: {exc}")
            spark.stop()
            return 1

    if not trained:
        print("ERROR: No model was trained successfully.")
        spark.stop()
        return 1

    summary = update_latest_summary()
    print(f"Updated latest model summary: {latest_model_summary_path()}")
    if summary.get("best_accuracy"):
        best = summary["best_accuracy"]
        print(f"Best accuracy so far: {best.get('model_name')} = {best.get('accuracy'):.4f}")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(train_and_evaluate())
