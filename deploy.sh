#!/bin/bash
set -e  # 有錯就直接停

echo "===== [INFO] 開始部署 Airflow ====="

# 1️ 停掉現有容器（如果有的話）
echo "[INFO] 停止舊的容器（如果有）"
docker compose down

# 2️ 確保 logs 目錄存在並設權限
echo "[INFO] 確保 logs 目錄存在並設置權限"
mkdir -p ./logs
sudo chown -R 50000:50000 ./logs

# 3️ 啟動Postgres
echo "[INFO] 啟動Postgres..."
docker compose up -d postgres

# 4️ 等待Postgres健康檢查通過
echo "[INFO] 等待Postgres啟動完成..."
while ! docker exec airflow-postgres pg_isready -U airflow > /dev/null 2>&1; do
    echo "[INFO] Postgres尚未就緒，等待2秒..."
    sleep 2
done

# 5️ 執行airflow db migrate
echo "[INFO] 執行airflow db migrate..."
docker compose run --rm airflow-webserver airflow db migrate

# 6️ 啟動webserver和scheduler
echo "[INFO] 啟動webserver和scheduler..."
docker compose up -d

# 7️ 最後確認狀態
echo "[INFO] 容器狀態："
docker compose ps

echo "===== [INFO] Airflow部署完成 ====="
