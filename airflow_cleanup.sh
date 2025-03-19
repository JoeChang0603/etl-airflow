#!/usr/bin/env bash

# Delete airflow logs files
LOG_DIR="/root/data-warehouse/logs"
echo "LOG_DIR is: $LOG_DIR"
find "$LOG_DIR" -type f -mtime +14 -exec rm -f {} \;
echo "Cleanup done."

# Delete backend db data
TARGET_DATE="$(date -u -v-14d +"%Y-%m-%d %H:%M:%S")"
docker compose exec -it airflow-webserver \
    airflow db clean --tables dag_run,task_instance,xcom,log \
                       --clean-before-timestamp "$TARGET_DATE" \
                       --yes

exit 0
