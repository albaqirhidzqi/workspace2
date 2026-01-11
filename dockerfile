# Gunakan image Apache Airflow terbaru
FROM apache/airflow:latest

# Pindah ke user root untuk instalasi dependensi sistem
USER root

# Perbarui paket dan instal paket pengembangan yang diperlukan
RUN apt-get update && \
    apt-get install -y \
        libpq-dev \
        gcc && \
    rm -rf /var/lib/apt/lists/*

# Kembali ke user airflow
USER airflow

# Instal provider Airbyte
RUN pip install 'apache-airflow-providers-airbyte==2.1.3'

# Instal dbt-core dan dbt-postgres
RUN pip install "dbt-core==1.8.1" "dbt-postgres==1.8.1"