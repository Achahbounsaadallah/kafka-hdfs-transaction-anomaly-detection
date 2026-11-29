
FROM apache/airflow:2.10.5-python3.11

USER root

# Docker CLI pour les tâches Airflow
RUN apt-get update \
    && apt-get install -y --no-install-recommends docker.io \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Dépendances Python
RUN pip install --no-cache-dir \
    kafka-python==2.0.2 \
    pandas==2.2.3 \
    psycopg2-binary==2.9.10

COPY --chown=airflow:root start-airflow.sh /opt/airflow/start-airflow.sh

USER root

RUN sed -i 's/\r$//' /opt/airflow/start-airflow.sh \
    && chmod +x /opt/airflow/start-airflow.sh

USER airflow
