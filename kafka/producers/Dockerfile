# Analygen SmartCity Intelligence Platform — Multi-Domain Event Producers
# Builds kafka/producers/multi_topic_producer.py, which continuously streams
# payments, rider GPS, mobile money, clickstream, and weather events to Kafka
# — the same role order_producer.py plays for orders, just for the other
# 5 topics promised in the README's "6 Kafka topics" claim.
FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir \
    confluent-kafka==2.3.0 \
    faker==22.0.0 \
    pydantic==1.10.13 \
    prometheus-client==0.19.0 \
    python-dotenv==1.0.0

COPY kafka /app/kafka
COPY data_generator /app/data_generator

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

EXPOSE 8002

ENTRYPOINT ["python", "-m", "kafka.producers.multi_topic_producer"]
CMD ["streaming", "--domains", "payments,riders_gps,mobile_money,clickstream,weather", "--events-per-second", "40"]
