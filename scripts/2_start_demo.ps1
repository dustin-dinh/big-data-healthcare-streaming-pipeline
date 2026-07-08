Write-Host "=============================================" -ForegroundColor Green
Write-Host "   KICH HOAT LUONG STREAMING REAL-TIME       " -ForegroundColor Green
Write-Host "=============================================" -ForegroundColor Green

# 1. Kích hoạt Kafka Producer (Sẽ mở một cửa sổ nhỏ giấu đi)
Write-Host "`n[1/3] Dang khoi dong thiet bi phat du lieu (Kafka Producer)..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "Title 'Kafka Producer'; docker exec -it dll-jupyter python work/src/ingestion/kafka_producer.py" -WindowStyle Normal

Start-Sleep -Seconds 3 

# 2. Kích hoạt Spark ETL (Sẽ mở cửa sổ thứ 2)
Write-Host "[2/3] Dang khoi dong AI & Medallion Pipeline (Spark Streaming)..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "Title 'Spark ETL Engine'; docker exec -u root -it dll-spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/project/src/processing/spark_etl.py" -WindowStyle Normal

Start-Sleep -Seconds 10 

# 3. Vòng lặp Serving Layer (Chạy trực tiếp ở cửa sổ chính)
Write-Host "[3/3] Dang kich hoat may bom du lieu len Grafana (Serving Layer)..." -ForegroundColor Cyan
Write-Host "--- HAY MO GRAFANA LEN NGAY BAY GIO! (Bam Ctrl+C de dung luong) ---`n" -ForegroundColor Yellow

while ($true) { 
    Write-Host "[$(Get-Date -Format 'HH:mm:ss')] Dang quet du lieu moi..." -ForegroundColor DarkGray
    docker exec -it dll-jupyter python work/src/processing/serving_layer.py
    Start-Sleep -Seconds 5 
}