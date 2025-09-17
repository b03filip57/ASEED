# App Dockerfile: Spark Structured Streaming Kafka app
# Small, compatible base with Java + Python
# --- Filter stage: use Spark image with Java+Python preinstalled (no apt) ---
FROM bitnami/spark:3.5.1 AS filter
WORKDIR /app
COPY chat-filter /app/chat-filter

# Persist Spark checkpoints
VOLUME ["/chkpt"]

# Default envs
ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
    INPUT_TOPIC=chat-messages \
    OUTPUT_TOPIC=chat-messages-clean \
    CHECKPOINT_DIR=/chkpt \
    SPARK_JARS_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1

# Run with spark-submit so PySpark runs against the bundled Spark
CMD ["/opt/bitnami/spark/bin/spark-submit", \
     "--conf", "spark.sql.shuffle.partitions=2", \
     "--conf", "spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1", \
     "/app/chat-filter/profanity_stream.py"]

# --- Gateway stage: pure Python image ---
FROM python:3.11-slim AS gateway
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY gateway/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY gateway /app/gateway
ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
    INPUT_TOPIC=chat-messages \
    OUTPUT_TOPIC=chat-messages-clean \
    GROUP_ID=ws-gateway
EXPOSE 8000
CMD ["uvicorn", "gateway.app:app", "--host", "0.0.0.0", "--port", "8000"]

 
