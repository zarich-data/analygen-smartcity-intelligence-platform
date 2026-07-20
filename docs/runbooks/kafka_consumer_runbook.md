# Runbook: Kafka Consumer Operations

## On-Call Alert: Consumer Lag > 15 Minutes

### Severity: P2

### Steps

1. **Assess lag**
   ```bash
   docker exec analygen_kafka kafka-consumer-groups.sh \
     --bootstrap-server kafka:29092 \
     --group bronze_consumer_group --describe
   ```
   Note: LAG column per partition.

2. **Check consumer health**
   ```bash
   docker logs analygen_kafka_consumer --tail 100
   ```
   Look for: `DeserializationError`, `S3UploadError`, `ConnectionRefusedError`

3. **Restart consumer** (usually resolves transient network issues)
   ```bash
   docker-compose restart kafka-consumer
   # Wait 2 min, re-check lag
   ```

4. **If DLQ is growing** (messages being sent to dead letter queue)
   ```bash
   python kafka/dlq/dlq_replay.py --topic orders.v1.ghana --dry-run
   # If dry-run looks OK:
   python kafka/dlq/dlq_replay.py --topic orders.v1.ghana
   ```

5. **If lag > 100,000 messages**: scale consumer instances
   ```bash
   docker-compose up -d --scale kafka-consumer=3
   ```

### Escalation
- 30 min with no improvement → page senior data engineer
- Data > 24h stale → P1, wake on-call lead
