FROM bitnami/spark:3.4.0

USER root

WORKDIR /opt/spark/app

# Install Python requirements
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-fetch Delta Lake jar dependencies so they are cached inside the image
RUN spark-shell --packages io.delta:delta-core_2.12:2.4.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 --eval "sys.exit(0)"

COPY spark_streaming_job.py .

USER 1001

ENTRYPOINT ["spark-submit", "--packages", "io.delta:delta-core_2.12:2.4.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0", "spark_streaming_job.py"]
