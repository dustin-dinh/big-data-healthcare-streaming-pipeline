from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# 1. Cấu hình mặc định
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1, # Đổi thành 1 lần để test cho nhanh, không phải đợi 9 phút nữa
    'retry_delay': timedelta(minutes=1),
}

# 2. Khởi tạo DAG
dag = DAG(
    'fitbit_medallion_pipeline',
    default_args=default_args,
    description='End-to-End Big Data Healthcare Pipeline',
    schedule_interval=timedelta(days=1),
    catchup=False
)

# ==========================================
# 3. ĐỊNH NGHĨA CÁC TASKS (Nhiệm vụ)
# ==========================================

# Task 1: Check file (Nhờ máy Jupyter kiểm tra trong ổ cứng /data)
check_source_data = BashOperator(
    task_id='check_source_data',
    bash_command='docker exec dll-jupyter test -f /data/raw/hourly_fitbit_sema_df_unprocessed.csv',
    dag=dag,
)

# Task 2: Kafka Producer (Nhờ Jupyter chạy ngầm bằng cờ -d)
run_kafka_producer = BashOperator(
    task_id='run_kafka_producer',
    # Cờ -d giúp lệnh chạy nền, Airflow không bị treo chờ đợi
    bash_command='docker exec -d dll-jupyter python /home/jovyan/work/src/ingestion/kafka_producer.py',
    dag=dag,
)

# Task 3: Spark ETL (Nhờ Spark Master chạy ngầm bằng cờ -d)
run_spark_etl = BashOperator(
    task_id='run_spark_etl',
    # Gọi sang máy dll-spark-master để kích hoạt
    bash_command='docker exec -d dll-spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/project/src/processing/spark_etl.py',
    dag=dag,
)

# ==========================================
# 4. THIẾT LẬP LUỒNG CHẠY (Dependency)
# ==========================================
check_source_data >> [run_kafka_producer, run_spark_etl]