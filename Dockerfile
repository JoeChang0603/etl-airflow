FROM apache/airflow:2.10.5-python3.9

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/airflow/logs && \
    chown -R airflow: /opt/airflow/logs

USER airflow
WORKDIR /opt/airflow

COPY requirements.txt ./requirements.txt

RUN python -m venv .venv && \
    . .venv/bin/activate && \
    uv pip install --upgrade pip setuptools wheel && \
    uv pip install -r requirements.txt

ENV VIRTUAL_ENV="/opt/airflow/.venv"
ENV PATH="$VIRTUAL_ENV/bin:/home/airflow/.local/bin:$PATH"

CMD ["bash"]
