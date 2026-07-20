# Analygen SmartCity Intelligence Platform — Bronze Consumer
# Builds the kafka/consumers/bronze_consumer.py service that writes
# Kafka topics into the MinIO Bronze layer.
FROM python:3.11-slim

WORKDIR /app

# librdkafka is required by confluent-kafka's C extension
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir \
    confluent-kafka==2.3.0 \
    boto3==1.34.14 \
    botocore==1.34.14 \
    prometheus-client==0.19.0 \
    python-dotenv==1.0.0

COPY kafka /app/kafka
COPY data_generator /app/data_generator

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

EXPOSE 8001

ENTRYPOINT ["python", "-m", "kafka.consumers.bronze_consumer"]
CMD ["--topics", "orders.v1.ghana,payments.v1.ghana,riders.gps.v1.ghana,mobile_money.v1.ghana,clickstream.v1.ghana,weather.v1.ghana"]
