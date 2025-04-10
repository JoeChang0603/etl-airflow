FROM apache/airflow:2.10.5-python3.9
USER root
RUN mkdir -p /opt/airflow/logs \
    && chown -R airflow: /opt/airflow/logs

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
# 確保 airflow 可用
ENV PATH="/home/airflow/.local/bin:${PATH}"
# 啟動 bash，確保 interactive shell 可用
CMD ["bash"]