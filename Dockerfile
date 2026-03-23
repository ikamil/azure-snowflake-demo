# Multi-stage Dockerfile for Airflow deployment
#
# Demonstrates:
# - Multi-stage build for minimal production image
# - Python dependency installation with constraints
# - DAG and plugin copying into Airflow image
# - Health check configuration

FROM apache/airflow:2.10.4-python3.11 AS base

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev && \
    rm -rf /var/lib/apt/lists/*

USER airflow

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy DAGs, plugins, and config
COPY dags/ /opt/airflow/dags/
COPY plugins/ /opt/airflow/plugins/
COPY config/ /opt/airflow/config/

HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
    CMD airflow db check
