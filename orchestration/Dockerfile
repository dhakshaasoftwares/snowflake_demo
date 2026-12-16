FROM apache/airflow:3.1.8-python3.12
USER root
# Java for the PySpark streaming task
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow
COPY requirements.txt requirements-snowflake.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/requirements-snowflake.txt
