# Airflow image for Big Project 2
# - Airflow + Cosmos in the main environment (Airflow version pinned so pip cannot change it)
# - dbt in its own venv at /opt/airflow/dbt_venv, used by Cosmos via
#   ExecutionConfig(dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt")
ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG DBT_CORE_VERSION=1.11.17
ARG DBT_BIGQUERY_VERSION=1.11.3

# Airflow environment: Cosmos (+ anything else in requirements.txt)
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements.txt

# Separate venv for dbt so its dependencies never conflict with Airflow's
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
      "dbt-core==${DBT_CORE_VERSION}" \
      "dbt-bigquery==${DBT_BIGQUERY_VERSION}"

ENV DBT_VENV_PATH=/opt/airflow/dbt_venv
