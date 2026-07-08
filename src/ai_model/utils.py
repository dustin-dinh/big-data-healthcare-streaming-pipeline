"""Shared utilities for Spark MLlib model training and comparison."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
from pyspark.sql.window import Window


TARGET = "Health_Risk_Level"
LABEL_COL = "label"
FEATURES_COL = "features"
RISK_LABELS = ["Low Risk", "Moderate Risk", "High Risk"]

EXCLUDED_FEATURES = {
    TARGET,
    LABEL_COL,
    FEATURES_COL,
    "id",
    "date",
    "hour",
    "steps",
    "calories",
    "activity_score",
    "risk_score",
    "risk_reason",
    "low_activity_flag",
    "abnormal_bpm_flag",
    "poor_sleep_flag",
    "bmi_risk_flag",
    "negative_mood_flag",
    "positive_mood_flag",
    "steps_anomaly_level",
    "bpm_anomaly_level",
    "steps_z_score",
    "bpm_z_score",
}


def project_base_dir() -> Path:
    return Path(__file__).resolve().parents[2]


def data_dir() -> Path:
    if Path("/data").exists():
        return Path("/data")
    return project_base_dir() / "data"


def gold_data_path() -> Path:
    return data_dir() / "gold"


def model_dir() -> Path:
    return data_dir() / "models"


def runs_dir() -> Path:
    return data_dir() / "runs"


def spark_session(app_name: str = "HealthCare_Spark_MLlib_Training") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )


def read_current_run_id() -> str:
    current_file = runs_dir() / "current_run_id.txt"
    if current_file.exists():
        try:
            return current_file.read_text(encoding="utf-8").strip()
        except OSError:
            return ""

    flat_runs = sorted(runs_dir().glob("RUN_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    if flat_runs:
        return flat_runs[0].stem

    nested_runs = sorted(
        (p for p in runs_dir().glob("RUN_*") if p.is_dir()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    return nested_runs[0].name if nested_runs else ""


def latest_gold_data_version() -> dict[str, Any]:
    run_id = read_current_run_id()
    if not run_id:
        return {}
    version_file = runs_dir() / run_id / "data_versions.json"
    if not version_file.exists():
        return {"pipeline_run_id": run_id, "note": "No data_versions.json found for this run."}
    try:
        payload = json.loads(version_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"pipeline_run_id": run_id, "note": "Could not read data_versions.json."}
    if isinstance(payload, dict):
        return payload.get("gold", payload)
    return {"pipeline_run_id": run_id, "note": "Unexpected data version format."}


def append_jsonl(path: Path, row: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def load_gold_data(spark: SparkSession, max_rows: int | None = None) -> DataFrame:
    path = gold_data_path()
    if not path.exists():
        raise FileNotFoundError(f"Gold data path does not exist: {path}")
    df = spark.read.parquet(str(path))
    if max_rows and max_rows > 0:
        sort_cols = [F.col(c) for c in ["date", "hour"] if c in df.columns]
        if sort_cols:
            df = df.orderBy(*sort_cols)
        df = df.limit(max_rows)
    return df


def target_distribution(df: DataFrame) -> dict[str, int]:
    if LABEL_COL not in df.columns:
        return {}
    rows = df.groupBy(LABEL_COL).count().orderBy(LABEL_COL).collect()
    return {str(int(row[LABEL_COL])): int(row["count"]) for row in rows}


def _numeric_candidate_columns(df: DataFrame) -> list[str]:
    columns: list[str] = []
    for field in df.schema.fields:
        if field.name in EXCLUDED_FEATURES:
            continue
        if isinstance(field.dataType, NumericType):
            columns.append(field.name)
        elif field.dataType.simpleString() in {"string", "boolean"}:
            columns.append(field.name)
    return columns


def prepare_model_frame(df: DataFrame) -> tuple[DataFrame, list[str]]:
    if TARGET not in df.columns:
        raise ValueError(f"Target column '{TARGET}' was not found in Gold data.")

    if df.rdd.isEmpty():
        raise ValueError("Gold data is empty.")

    frame = df.withColumn(LABEL_COL, F.col(TARGET).cast("double")).dropna(subset=[LABEL_COL])
    if frame.rdd.isEmpty():
        raise ValueError(f"Target column '{TARGET}' has no valid numeric values.")

    feature_cols: list[str] = []
    for source_col in _numeric_candidate_columns(frame):
        feature_col = f"feature_{source_col}"
        candidate = frame.withColumn(feature_col, F.col(source_col).cast("double"))
        stats = candidate.select(
            F.count(F.col(feature_col)).alias("non_null_count"),
            F.countDistinct(F.col(feature_col)).alias("distinct_count"),
        ).first()
        non_null_count = int(stats["non_null_count"] or 0)
        distinct_count = int(stats["distinct_count"] or 0)
        if non_null_count == 0 or distinct_count <= 1:
            continue
        frame = candidate
        feature_cols.append(feature_col)

    if not feature_cols:
        raise ValueError("No usable numeric feature columns were found for Spark MLlib training.")

    fill_values: dict[str, float] = {}
    for feature_col in feature_cols:
        try:
            quantiles = frame.approxQuantile(feature_col, [0.5], 0.01)
        except Exception:
            quantiles = []
        fill_values[feature_col] = float(quantiles[0]) if quantiles else 0.0

    frame = frame.fillna(fill_values)
    assembler = VectorAssembler(inputCols=feature_cols, outputCol=FEATURES_COL, handleInvalid="keep")
    assembled = assembler.transform(frame).select(
        "*",
        F.col(LABEL_COL).cast("double").alias("_label_for_model"),
    ).drop(LABEL_COL).withColumnRenamed("_label_for_model", LABEL_COL)

    return assembled, feature_cols


def split_train_test(df: DataFrame, test_size: float = 0.2) -> tuple[DataFrame, DataFrame, str]:
    has_time = "date" in df.columns
    if has_time:
        ordered = df.withColumn("_sort_date", F.to_timestamp("date"))
        if ordered.filter(F.col("_sort_date").isNotNull()).limit(1).count() > 0:
            if "hour" in ordered.columns:
                ordered = ordered.withColumn("_sort_hour", F.col("hour").cast("double"))
                sort_cols = [F.col("_sort_date").asc_nulls_last(), F.col("_sort_hour").asc_nulls_last()]
            else:
                sort_cols = [F.col("_sort_date").asc_nulls_last()]
            windowed = ordered.withColumn("_row_number", F.row_number().over(Window.orderBy(*sort_cols)))
            row_count = windowed.count()
            split_index = max(1, int(row_count * (1 - test_size)))
            if split_index >= row_count:
                split_index = row_count - 1
            train_df = windowed.filter(F.col("_row_number") <= split_index).drop("_sort_date", "_sort_hour", "_row_number")
            test_df = windowed.filter(F.col("_row_number") > split_index).drop("_sort_date", "_sort_hour", "_row_number")
            return train_df, test_df, "walk_forward_time_split"

    train_df, test_df = df.randomSplit([1 - test_size, test_size], seed=42)
    return train_df, test_df, "spark_random_split"


def model_runs_path() -> Path:
    return model_dir() / "model_runs.jsonl"


def latest_model_summary_path() -> Path:
    return model_dir() / "latest_model_summary.json"
