import json
import os
import sys
import time

import pandas as pd
from kafka import KafkaProducer


sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config


STREAM_DELAY_SECONDS = float(os.getenv("STREAM_DELAY_SECONDS", "0.05"))
SIMULATED_HOUR_DELAY_SECONDS = float(os.getenv("SIMULATED_HOUR_DELAY_SECONDS", "3.0"))


def json_serializer(data):
    return json.dumps(data, allow_nan=False).encode("utf-8")


def create_producer():
    print(f"Connecting to Kafka broker at {config.KAFKA_BOOTSTRAP_SERVERS}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=json_serializer,
        )
        print("Kafka connection ready.")
        return producer
    except Exception as exc:
        print(f"Kafka connection failed: {exc}")
        sys.exit(1)


def sort_by_day_hour_user(df, user_col):
    """Stream one time slice across all selected users before moving forward."""
    sort_cols = []

    if "date" in df.columns:
        df["_stream_date"] = pd.to_datetime(df["date"], errors="coerce")
        sort_cols.append("_stream_date")

    if "hour" in df.columns:
        df["_stream_hour"] = pd.to_numeric(df["hour"], errors="coerce").fillna(0)
        sort_cols.append("_stream_hour")

    user_order = {user_id: index for index, user_id in enumerate(config.TOP_7_USERS)}
    df["_stream_user_order"] = df[user_col].map(user_order).fillna(len(user_order)).astype(int)
    sort_cols.append("_stream_user_order")

    ordered = df.sort_values(sort_cols, kind="mergesort").drop(
        columns=[c for c in ["_stream_date", "_stream_hour", "_stream_user_order"] if c in df.columns]
    )
    return ordered


def stream_data(producer):
    print(f"Reading dataset from: {config.RAW_DATA_PATH}")
    try:
        df = pd.read_csv(config.RAW_DATA_PATH)
    except FileNotFoundError:
        print("CSV file was not found. Please check data/raw.")
        sys.exit(1)

    user_col = "id" if "id" in df.columns else df.columns[0]
    df_filtered = df[df[user_col].isin(config.TOP_7_USERS)].copy()
    df_filtered = sort_by_day_hour_user(df_filtered, user_col)

    print(
        "Streaming "
        f"{len(df_filtered)} records for {df_filtered[user_col].nunique()} users "
        "ordered by date -> hour -> TOP_7_USERS order."
    )

    print(
        "Producer pacing: "
        f"{STREAM_DELAY_SECONDS}s between records, "
        f"{SIMULATED_HOUR_DELAY_SECONDS}s between simulated hourly time slices."
    )

    df_cleaned = df_filtered.astype(object).where(pd.notnull(df_filtered), None)

    if {"date", "hour"}.issubset(df_cleaned.columns):
        grouped = df_cleaned.groupby(["date", "hour"], sort=False, dropna=False)
        for (date_value, hour_value), time_slice in grouped:
            print(
                f"Streaming simulated hour date={date_value} hour={hour_value} "
                f"records={len(time_slice)}"
            )
            for index, row in time_slice.iterrows():
                record = row.to_dict()
                producer.send(config.KAFKA_TOPIC_RAW, value=record)
                producer.flush()
                print(f"[{index}] Sent user={record.get(user_col)} date={date_value} hour={hour_value}")
                time.sleep(STREAM_DELAY_SECONDS)
            print(f"Completed simulated hour date={date_value} hour={hour_value}")
            time.sleep(SIMULATED_HOUR_DELAY_SECONDS)
        return

    for index, row in df_cleaned.iterrows():
        record = row.to_dict()
        producer.send(config.KAFKA_TOPIC_RAW, value=record)
        producer.flush()
        print(f"[{index}] Sent user={record.get(user_col)}")
        time.sleep(STREAM_DELAY_SECONDS)


if __name__ == "__main__":
    producer = create_producer()
    try:
        stream_data(producer)
    except KeyboardInterrupt:
        print("\nStreaming stopped safely.")
    finally:
        producer.close()
