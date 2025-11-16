FROM apache/airflow:2.6.3-python3.10

USER root
RUN apt-get update && apt-get install -y git build-essential
USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

USER root
RUN mkdir -p /opt/airflow/data /opt/airflow/sql && chown -R airflow: /opt/airflow/data /opt/airflow/sql
USER airflow
