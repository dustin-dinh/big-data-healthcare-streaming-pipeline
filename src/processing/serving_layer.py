import json
import os
import warnings
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine

warnings.filterwarnings("ignore")


if os.path.exists("/data"):
    GOLD_PATH = "/data/gold"
    RUNS_PATH = "/data/runs"
    DB_URL = os.getenv(
        "POSTGRES_DB_URL",
        "postgresql://admin:postgres_password_change_me@dll-postgres:5432/healthcaredb",
    )
else:
    print("This script must run inside the Jupyter container to access /data.")
    raise SystemExit(1)


def load_pipeline_runs() -> pd.DataFrame:
    runs_dir = Path(RUNS_PATH)
    if not runs_dir.exists():
        return pd.DataFrame()

    rows = []
    for run_file in runs_dir.glob("RUN_*.json"):
        try:
            rows.append(json.loads(run_file.read_text(encoding="utf-8")))
        except Exception as exc:
            print(f"Skipping invalid run metadata {run_file}: {exc}")
    return pd.DataFrame(rows)


def push_to_postgres():
    print(f"Reading Gold data from {GOLD_PATH}...")
    try:
        df = pd.read_parquet(GOLD_PATH)
        print(f"Loaded {len(df)} records. Connecting to PostgreSQL...")
    except Exception as exc:
        print(f"Could not read Gold Parquet: {exc}")
        return

    try:
        engine = create_engine(DB_URL)
        df.to_sql("gold_health_data", engine, if_exists="replace", index=False)
        print("Gold data was written to PostgreSQL table gold_health_data.")

        runs_df = load_pipeline_runs()
        if not runs_df.empty:
            runs_df.to_sql("pipeline_runs", engine, if_exists="replace", index=False)
            print("Pipeline run metadata was written to PostgreSQL table pipeline_runs.")
    except Exception as exc:
        print(f"PostgreSQL write failed: {exc}")


if __name__ == "__main__":
    push_to_postgres()
