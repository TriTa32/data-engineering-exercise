FROM apache/airflow:2.10.4

# Switch to root to install system dependencies
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user to install python packages
USER airflow
RUN pip install --no-cache-dir \
    pandas \
    psycopg2-binary \
    dbt-core==1.8.0 \
    dbt-postgres==1.8.0