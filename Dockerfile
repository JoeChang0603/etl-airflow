FROM apache/airflow:2.10.5-python3.11

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/airflow/logs && \
    chown -R airflow: /opt/airflow

USER airflow
WORKDIR /opt/airflow

ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy

COPY pyproject.toml ./
COPY uv.lock ./

RUN --mount=type=cache,target=/home/airflow/.cache/uv \
    uv sync --frozen --no-dev

COPY . ./
RUN uv venv && uv sync --frozen --no-dev

CMD ["bash"]
