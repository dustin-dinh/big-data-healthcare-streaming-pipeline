"""Collect a safe latency benchmark snapshot for the local pipeline.

This script is intentionally conservative: it does not reset data or kill
streaming jobs. It records the timing evidence currently available from
Bronze/Silver/Gold files and PostgreSQL if reachable.
"""

from __future__ import annotations

import argparse
import csv
import os
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd


def data_dir() -> Path:
    if Path("/data").exists():
        return Path("/data")
    return Path(__file__).resolve().parents[2] / "data"


def parquet_files(path: Path) -> list[Path]:
    if not path.exists():
        return []
    return sorted(path.rglob("*.parquet"), key=lambda item: item.stat().st_mtime)


def layer_snapshot(layer: str, path: Path, count_rows: bool = True) -> dict[str, Any]:
    files = parquet_files(path)
    row_count: int | None = None
    note = ""
    if files and count_rows:
        try:
            row_count = int(pd.read_parquet(path).shape[0])
        except Exception as exc:
            note = f"row_count unavailable: {exc}"
    return {
        "layer": layer,
        "path": str(path),
        "file_count": len(files),
        "total_size_bytes": sum(file.stat().st_size for file in files),
        "row_count": row_count,
        "first_file_time": datetime.fromtimestamp(files[0].stat().st_mtime) if files else None,
        "latest_file_time": datetime.fromtimestamp(files[-1].stat().st_mtime) if files else None,
        "note": note,
    }


def postgres_count() -> tuple[int | None, datetime | None, str]:
    db_url = os.getenv(
        "BENCHMARK_DB_URL",
        os.getenv(
            "POSTGRES_DB_URL",
            "postgresql://admin:postgres_password_change_me@dll-postgres:5432/healthcaredb",
        ),
    )
    try:
        from sqlalchemy import create_engine, text

        engine = create_engine(db_url)
        with engine.connect() as connection:
            count = connection.execute(text("select count(*) from gold_health_data")).scalar()
        return int(count), datetime.now(), ""
    except Exception as exc:
        return None, None, f"PostgreSQL unavailable: {exc}"


def seconds_between(start: datetime | None, end: datetime | None) -> float | None:
    if not start or not end:
        return None
    return round((end - start).total_seconds(), 3)


def read_current_run_id(base: Path) -> str:
    current = base / "runs" / "current_run_id.txt"
    if current.exists():
        try:
            return current.read_text(encoding="utf-8").strip()
        except OSError:
            pass
    runs = sorted((base / "runs").glob("RUN_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    return runs[0].stem if runs else ""


def append_result(row: dict[str, Any], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    exists = output_path.exists()
    with output_path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(row.keys()))
        if not exists:
            writer.writeheader()
        writer.writerow(row)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Collect local pipeline benchmark evidence.")
    parser.add_argument("--scenario-name", default="artifact_snapshot")
    parser.add_argument("--num-users", type=int, default=0)
    parser.add_argument("--max-records", type=int, default=0)
    parser.add_argument("--run-id", default="")
    parser.add_argument("--output", default="")
    parser.add_argument("--skip-row-count", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    base = data_dir()
    run_id = args.run_id or read_current_run_id(base)
    benchmark_id = f"BENCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    output_path = Path(args.output) if args.output else base / "runs" / "benchmark_results.csv"

    bronze = layer_snapshot("bronze", base / "bronze", count_rows=not args.skip_row_count)
    silver = layer_snapshot("silver", base / "silver", count_rows=not args.skip_row_count)
    gold = layer_snapshot("gold", base / "gold", count_rows=not args.skip_row_count)
    pg_count, pg_time, pg_note = postgres_count()

    producer_start = bronze["first_file_time"]
    producer_end = bronze["latest_file_time"]
    error_parts = [item["note"] for item in [bronze, silver, gold] if item["note"]]
    if pg_note:
        error_parts.append(pg_note)

    row = {
        "benchmark_id": benchmark_id,
        "run_id": run_id,
        "scenario_name": args.scenario_name,
        "num_users": args.num_users,
        "max_records": args.max_records,
        "producer_start_time": producer_start.isoformat(timespec="seconds") if producer_start else "",
        "producer_end_time": producer_end.isoformat(timespec="seconds") if producer_end else "",
        "bronze_available_time": bronze["first_file_time"].isoformat(timespec="seconds") if bronze["first_file_time"] else "",
        "silver_available_time": silver["first_file_time"].isoformat(timespec="seconds") if silver["first_file_time"] else "",
        "gold_available_time": gold["first_file_time"].isoformat(timespec="seconds") if gold["first_file_time"] else "",
        "postgres_available_time": pg_time.isoformat(timespec="seconds") if pg_time else "",
        "kafka_to_bronze_seconds": seconds_between(producer_start, bronze["first_file_time"]),
        "bronze_to_silver_seconds": seconds_between(bronze["first_file_time"], silver["first_file_time"]),
        "silver_to_gold_seconds": seconds_between(silver["first_file_time"], gold["first_file_time"]),
        "gold_to_postgres_seconds": seconds_between(gold["latest_file_time"], pg_time),
        "total_latency_seconds": seconds_between(producer_start, pg_time or gold["latest_file_time"]),
        "bronze_file_count": bronze["file_count"],
        "silver_file_count": silver["file_count"],
        "gold_file_count": gold["file_count"],
        "gold_row_count": gold["row_count"],
        "postgres_row_count": pg_count,
        "status": "SUCCESS" if gold["file_count"] else "NO_GOLD_DATA",
        "error_message": " | ".join(error_parts),
    }
    append_result(row, output_path)
    print(f"Benchmark result written to: {output_path}")
    print(row)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
