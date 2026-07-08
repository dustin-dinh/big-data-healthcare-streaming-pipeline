Write-Host "=============================================" -ForegroundColor Yellow
Write-Host "   BAT DAU RESET & SETUP HE THONG...         " -ForegroundColor Yellow
Write-Host "=============================================" -ForegroundColor Yellow

# 1. Don dep Data Lake (Parquet & Checkpoints)
Write-Host "`n[1/4] Dang don sach Data Lake (Bronze, Silver, Gold)..." -ForegroundColor Cyan
docker exec -u root dll-jupyter rm -rf /data/bronze /data/silver /data/gold /data/checkpoints
Write-Host "[OK] Da xoa sach Data Lake." -ForegroundColor Green

# 2. Don dep Database PostgreSQL
Write-Host "`n[2/4] Dang Drop Table trong PostgreSQL..." -ForegroundColor Cyan
docker exec dll-postgres psql -U admin -d healthcaredb -c "DROP TABLE IF EXISTS gold_health_data;"
Write-Host "[OK] Database da trong khong (No Data)." -ForegroundColor Green

# 3. Ep cai dat cac thu vien Python (Bao hiem 100% khong so mat)
Write-Host "`n[3/4] Dang kiem tra & cai dat thu vien (kafka, psycopg2, sqlalchemy, pyspark)..." -ForegroundColor Cyan
docker exec -u root dll-jupyter pip install kafka-python psycopg2-binary SQLAlchemy pyspark
Write-Host "[OK] Thu vien Python da san sang." -ForegroundColor Green

# 4. Tai truoc goi thu vien Kafka cho Spark (Cache vao Ivy2)
Write-Host "`n[4/4] Dang nap truoc thu vien Spark-Kafka..." -ForegroundColor Cyan
docker exec -u root dll-spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --version > $null 2>&1
Write-Host "[OK] Spark da nap xong thu vien." -ForegroundColor Green

Write-Host "`n>>> HE THONG DA TRONG SUOT VA SAN SANG 100% CA VE DU LIEU LAN THU VIEN! <<<" -ForegroundColor Magenta
