# Airflow 2.9.3 on Python 3.10 (same minor version as the Spark image: PySpark requires driver/executor Python to match).
# Adds Java 17 + pyspark 3.5.1 (same version as the cluster) so tasks can spark-submit in client mode, and PyHive for HiveServer2.
FROM apache/airflow:2.9.3-python3.8
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
USER airflow
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/home/airflow/.local/lib/python3.8/site-packages/pyspark \
    PYTHONPATH=/opt/greencompute
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.8.txt" \
    pyspark==3.5.1 pandas pyarrow psutil python-dotenv pyhive thrift
