FROM apache/airflow:2.10.2

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libpq-dev \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

ARG AIRFLOW_VERSION=2.10.2
ARG PYTHON_VERSION=3.12
ARG CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY requirements.txt /requirements.txt
COPY dbt-requirements.txt /dbt-requirements.txt

RUN pip install --no-cache-dir \
    -r /requirements.txt \
    'astronomer-cosmos[dbt.postgres]==1.8.2' \
    --constraint "${CONSTRAINT_URL}"

RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
       -r /dbt-requirements.txt