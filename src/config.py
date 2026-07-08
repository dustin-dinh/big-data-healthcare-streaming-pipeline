import os

# KIỂM TRA MÔI TRƯỜNG CHẠY
if os.path.exists('/data'):
    DATA_DIR = '/data'
else:
    BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    DATA_DIR = os.path.join(BASE_DIR, 'data')

RAW_DATA_PATH = os.path.join(DATA_DIR, 'raw', 'hourly_fitbit_sema_df_unprocessed.csv')

# --- CẤU HÌNH KAFKA ---
KAFKA_BOOTSTRAP_SERVERS = ['dll-kafka:9092']
KAFKA_TOPIC_RAW = 'fitbit_hourly_raw'

# --- DANH SÁCH TOP 7 USERS THỰC TẾ ---
TOP_7_USERS = [
    '621e2fce67b776a240279baa',
    '621e32af67b776a24045b4cf',
    '621e366567b776a24076a727',
    '621e2f3967b776a240c654db',
    '621e33b067b776a240f39e56',
    '621e329067b776a2402ffad2',
    '621e326767b776a24012e179'
]