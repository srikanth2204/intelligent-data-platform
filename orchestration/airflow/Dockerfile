FROM apache/airflow:2.6.0-python3.10

USER root

# Install system dependencies (curl, git)
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    git \
    build-essential \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Install Python packages for Airflow, dbt, Great Expectations, MLflow
RUN pip install --no-cache-dir \
    dbt-snowflake>=1.5.0 \
    dbt-core>=1.5.0 \
    great-expectations>=0.16.0 \
    mlflow>=2.3.0 \
    scikit-learn>=1.2.0 \
    scipy>=1.10.0 \
    pandas>=2.0.0
