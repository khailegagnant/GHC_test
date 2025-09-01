FROM apache/airflow:2.8.1

# Switch to the root user to install system-level packages
USER root

# Install PostgreSQL client and development headers, plus a C compiler.
# - libpq-dev contains the pg_config tool needed to build psycopg2.
# - build-essential contains tools like gcc (a C compiler).
# clean up the apt cache to keep the image size down.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        libpq-dev \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \                       
    && rm -rf /var/lib/apt/lists/*


USER airflow


RUN pip install --no-cache-dir \
    apache-airflow-providers-postgres \
    apache-airflow-providers-mysql \
    dbt-core \
    dbt-postgres \
    dbt-mysql