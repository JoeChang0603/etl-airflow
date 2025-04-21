FROM apache/airflow:2.10.5-python3.11

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

USER airflow
WORKDIR /opt/airflow

ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy

COPY pyproject.toml ./
COPY uv.lock ./

RUN uv venv && \
    . .venv/bin/activate && \
    uv sync --frozen --no-dev

ENV VIRTUAL_ENV="/opt/airflow/.venv" \
    PATH="/opt/airflow/.venv/bin:${PATH}" \
    PYTHONPATH="/opt/airflow/.venv/lib/python3.11/site-packages:${PYTHONPATH}"

COPY dags/    /opt/airflow/dags
COPY plugins/ /opt/airflow/plugins

CMD ["webserver"]
