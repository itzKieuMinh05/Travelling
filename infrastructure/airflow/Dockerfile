FROM apache/airflow:2.9.1-python3.11

USER root
RUN pip install --no-cache-dir dbt-core==1.8.8 dbt-trino==1.8.2
USER airflow
