#!/bin/bash

# 設定 DAG 名稱與時間限制（分鐘）
DAG_IDS=("DATA_account_summary_1_minute")
THRESHOLD_MINUTES=10  # 超過 10 分鐘視為卡住

for DAG_ID in "${DAG_IDS[@]}"; do

    # 取得目前 UTC 時間
    NOW=$(date -u +"%Y-%m-%dT%H:%M:%S")
    NOW_EPOCH=$(date -u -d "$NOW" +%s)

    # 查找 running 任務
    docker compose exec -T airflow-worker airflow tasks list $DAG_ID --state running | tail -n +2 | while read line; do
        TASK_ID=$(echo "$line" | awk '{print $2}')
        EXEC_TIME=$(echo "$line" | awk '{print $3}')
        EXEC_EPOCH=$(date -u -d "$EXEC_TIME" +%s)

        ELAPSED_MINUTES=$(( (NOW_EPOCH - EXEC_EPOCH) / 60 ))

        if [ "$ELAPSED_MINUTES" -ge "$THRESHOLD_MINUTES" ]; then
            echo "⏱  Clearing stuck task: $DAG_ID.$TASK_ID at $EXEC_TIME ($ELAPSED_MINUTES mins)"
            docker compose exec -T airflow-worker airflow tasks clear $DAG_ID \
                --task_regex "^$TASK_ID$" \
                --start-date "$EXEC_TIME" \
                --end-date "$EXEC_TIME" \
                --only-running --yes
        fi
    done

done
