# Huong dan mo web nhanh

File nay dung khi ban muon khoi dong lai toan bo web/demo trong thu muc `DLL`.

## 1. Mo Docker Desktop

Mo Docker Desktop truoc va doi den khi Docker chay on dinh.

Kiem tra nhanh bang PowerShell:

```powershell
docker --version
docker compose version
```

## 2. Di vao dung thu muc du an

Mo PowerShell tai thu muc `DLL`, hoac chay:

```powershell
cd C:\Users\Admin\Documents\DLL
```

## 3. Khoi dong tat ca service

```powershell
docker compose up -d
```

Doi khoang 1-3 phut cho cac container len het. Kiem tra trang thai:

```powershell
docker compose ps
```

## 4. Mo web chinh

Mo trinh duyet va vao:

```text
http://localhost:8501
```

Day la giao dien Streamlit cua du an.

## 5. Neu muon chay demo realtime

Sau khi `docker compose up -d` xong, chay:

```powershell
.\scripts\2_start_demo.ps1
```

Script nay se:

- chay Kafka Producer de phat du lieu;
- chay Spark ETL de xu ly streaming;
- chay Serving Layer de dua du lieu len PostgreSQL/Grafana.

Luu y: cua so PowerShell dang chay script nay se lap lien tuc. Muon dung luong realtime thi bam `Ctrl + C`.

## 6. Cac trang quan trong

| Dich vu | Dia chi | Ghi chu |
| --- | --- | --- |
| Web Streamlit | `http://localhost:8501` | Web chinh |
| Grafana | `http://localhost:3000` | Dashboard, mat khau admin la `admin` |
| Airflow | `http://localhost:8081` | Dang nhap `admin` / `admin` |
| Spark UI | `http://localhost:8080` | Theo doi Spark |
| Jupyter | `http://localhost:8888` | Token la `123` |

## 7. Dung he thong

Dung luong streaming/demo:

```powershell
.\scripts\3_stop_system.ps1
```

Dung toan bo container:

```powershell
docker compose down
```

## 8. Reset du lieu demo

Chi chay lenh nay khi muon xoa du lieu demo cu va tao lai tu dau:

```powershell
.\scripts\1_reset_system.ps1
```

Lenh reset se xoa cac tang du lieu `data/bronze`, `data/silver`, `data/gold`, checkpoint va bang PostgreSQL trong container.

## Checklist sieu nhanh

```powershell
cd C:\Users\Admin\Documents\DLL
docker compose up -d
.\scripts\2_start_demo.ps1
```

Sau do mo:

```text
http://localhost:8501
```
