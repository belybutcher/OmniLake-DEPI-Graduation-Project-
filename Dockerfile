
FROM apache/airflow:3.3.2

USER root

# Install Java 17 for Apache Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

# Install PySpark while preserving the Airflow version
RUN pip install --no-cache-dir \
    "apache-airflow==3.3.2" \
    "pyspark==4.0.3" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.13.txt"
