#!/usr/bin/env bash

# Delete airflow logs files
LOG_DIR="/root/data-warehouse/logs"
echo "LOG_DIR is: $LOG_DIR"
find "$LOG_DIR" -mindepth 2 -mtime +7 -exec rm -rf {} \;
echo "Cleanup done."

# Delete backend db data
cd ~/data-warehouse
TARGET_DATE="$(date -d "7 days ago" +"%Y-%m-%d %H:%M:%S")"
docker compose exec -it airflow-webserver /bin/bash\ 
    airflow db clean --tables dag_run,task_instance,xcom,log \
                       --clean-before-timestamp "$TARGET_DATE" \
                       --yes

exit 0
