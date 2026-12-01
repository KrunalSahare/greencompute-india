# Spark 3.5.1 (Python 3) + the Python libraries the benchmark and jobs need. Used for master, worker and job submission.
FROM apache/spark:3.5.1-python3
USER root
RUN pip3 install --no-cache-dir "numpy<2" pandas pyarrow psutil python-dotenv
USER spark
ENV PYTHONPATH=/opt/greencompute \
    PYSPARK_PYTHON=python3
WORKDIR /opt/greencompute
