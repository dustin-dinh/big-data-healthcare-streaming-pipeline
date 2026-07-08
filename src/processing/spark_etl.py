from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window


DATA_DIR = "/data"
BRONZE_PATH = f"{DATA_DIR}/bronze"
SILVER_PATH = f"{DATA_DIR}/silver"
GOLD_PATH = f"{DATA_DIR}/gold"
CHECKPOINT_PATH = f"{DATA_DIR}/checkpoints/etl"


def normalize_schema(df):
    rename_map = {
        "bmi": "BMI",
        "TENSE/ANXIOUS": "TENSE_ANXIOUS",
        "RESTED/RELAXED": "RESTED_RELAXED",
        "WORK/SCHOOL": "WORK_SCHOOL",
    }
    for old, new in rename_map.items():
        if old in df.columns and new not in df.columns:
            df = df.withColumnRenamed(old, new)

    for c in ["H1", "_c0", "Unnamed: 0"]:
        if c in df.columns:
            df = df.drop(c)
    return df


def with_anomaly_level(df, value_col, output_col):
    if value_col not in df.columns or "id" not in df.columns:
        return df

    user_window = Window.partitionBy("id")
    mean_col = f"{value_col}_mean"
    std_col = f"{value_col}_std"
    z_col = f"{value_col}_z_score"

    df = df.withColumn(value_col, col(value_col).cast("double"))
    df = df.withColumn(mean_col, avg(col(value_col)).over(user_window))
    df = df.withColumn(std_col, stddev(col(value_col)).over(user_window))
    df = df.withColumn(
        z_col,
        when(col(std_col).isNull() | (col(std_col) == 0), lit(0.0))
        .otherwise(abs((col(value_col) - col(mean_col)) / col(std_col))),
    )
    df = df.withColumn(
        output_col,
        when(col(z_col) < 1.0, lit("normal"))
        .when(col(z_col) < 1.5, lit("green_minor"))
        .when(col(z_col) < 2.0, lit("yellow_moderate"))
        .otherwise(lit("red_critical")),
    )
    return df.drop(mean_col, std_col)


def process_micro_batch(batch_df, batch_id):
    """Process each Kafka micro-batch through Bronze, Silver, and Gold."""
    record_count = batch_df.count()
    if record_count == 0:
        return

    print(f"Processing batch {batch_id} with {record_count} records...")

    batch_df.write.mode("append").parquet(BRONZE_PATH)

    df_silver = normalize_schema(batch_df)
    drop_cols = [
        "spo2",
        "stress_score",
        "badgeType",
        "scl_avg",
        "step_goal",
        "min_goal",
        "max_goal",
        "Unnamed: 0",
    ]
    df_silver = df_silver.drop(*[c for c in drop_cols if c in df_silver.columns])

    if "BMI" in df_silver.columns:
        df_silver = df_silver.withColumn(
            "BMI",
            when(col("BMI") == "<19", "18.9").otherwise(col("BMI")).cast("float"),
        )

    if "sleep_duration" in df_silver.columns:
        df_silver = df_silver.withColumn(
            "sleep_duration",
            col("sleep_duration").cast("float") / 60000,
        )

    movement_cols = ["steps", "calories", "distance", "active_minutes"]
    df_silver = df_silver.fillna(
        0,
        subset=[c for c in movement_cols if c in df_silver.columns],
    )

    user_window = Window.partitionBy("id")
    for c in ["bpm", "resting_hr", "sleep_duration"]:
        if c in df_silver.columns:
            median_expr = expr(f"percentile_approx({c}, 0.5)")
            df_silver = df_silver.withColumn(c, coalesce(col(c), median_expr.over(user_window)))

    df_silver.write.mode("append").parquet(SILVER_PATH)

    df_gold = df_silver

    if "steps" in df_gold.columns and "calories" in df_gold.columns:
        df_gold = df_gold.withColumn("activity_score", col("steps") + col("calories"))

    if "activity_score" in df_gold.columns:
        label_window = Window.orderBy(col("activity_score").desc())
        df_gold = df_gold.withColumn("Health_Risk_Level", ntile(3).over(label_window) - 1)

    df_gold = with_anomaly_level(df_gold, "steps", "steps_anomaly_level")
    df_gold = with_anomaly_level(df_gold, "bpm", "bpm_anomaly_level")

    df_gold.write.mode("append").parquet(GOLD_PATH)
    print(f"Batch {batch_id} wrote Bronze, Silver, and Gold successfully.")


def main():
    print("Starting Spark session...")
    spark = SparkSession.builder.appName("HealthCare_Medallion_Streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw_csv_path = f"{DATA_DIR}/raw/hourly_fitbit_sema_df_unprocessed.csv"
    json_schema = spark.read.csv(raw_csv_path, header=True, inferSchema=True).schema

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "dll-kafka:9092")
        .option("subscribe", "fitbit_hourly_raw")
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_stream = kafka_stream.select(
        from_json(col("value").cast("string"), json_schema).alias("data")
    ).select("data.*")

    query = (
        parsed_stream.writeStream.foreachBatch(process_micro_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
