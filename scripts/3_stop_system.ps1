Write-Host "=============================================" -ForegroundColor Red
Write-Host "   DANG DUNG TOAN BO HE THONG STREAMING...   " -ForegroundColor Red
Write-Host "=============================================" -ForegroundColor Red

# 1. Tat cac cua so PowerShell phu (Kafka va Spark)
Write-Host "[1/2] Dang dong cac cua so chay ngam..." -ForegroundColor Cyan
Get-Process powershell | Where-Object { $_.MainWindowTitle -match "Kafka Producer" -or $_.MainWindowTitle -match "Spark ETL Engine" } | Stop-Process -Force
Write-Host "[OK] Da dong cac cua so phu." -ForegroundColor Green

# 2. Dung cac tien trinh ben trong Docker (De chac chan khong bi treo RAM)
Write-Host "[2/2] Dang giai phong tai nguyen trong Container..." -ForegroundColor Cyan
# Lenh nay se "giet" moi tien trinh Python hoac Spark-submit dang chay ngam neu co
docker exec dll-jupyter pkill -f python
docker exec dll-spark-master pkill -f spark-submit
Write-Host "[OK] Tat ca tien trinh da dung lai." -ForegroundColor Green

Write-Host "`n>>> HE THONG DA DUOC NGAT HOAN TOAN! <<<" -ForegroundColor Yellow