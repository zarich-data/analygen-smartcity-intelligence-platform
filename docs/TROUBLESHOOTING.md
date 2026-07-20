# Troubleshooting Guide

## Kafka Issues

### Consumer lag is growing
```bash
# Check consumer group lag
docker exec analygen_kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group bronze_consumer_group --describe

# Restart consumer if lagging > 10,000 messages
docker-compose restart kafka-consumer
```

### Topic not found
```bash
# List topics
docker exec analygen_kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# Create missing topic manually
docker exec analygen_kafka kafka-topics.sh \
  --create --topic orders.v1.ghana \
  --bootstrap-server localhost:9092 \
  --partitions 6 --replication-factor 1
```

## MinIO / Storage Issues

### Bucket not found
```bash
docker exec analygen_minio mc ls minio/
docker exec analygen_minio mc mb minio/bronze minio/silver minio/gold
```

### DuckDB can't read Parquet
```bash
# Test DuckDB httpfs connection
python -c "
import duckdb
con = duckdb.connect()
con.execute(\"INSTALL httpfs; LOAD httpfs;\")
con.execute(\"SET s3_endpoint='localhost:9000'; SET s3_use_ssl=false; SET s3_url_style='path';\")
print(con.execute(\"SELECT COUNT(*) FROM read_parquet('s3a://bronze/orders/**/*.parquet')\").fetchone())
"
```

## dbt Issues

### Model run fails with "relation does not exist"
```bash
# Ensure Bronze tables exist in Postgres
docker exec analygen_postgres psql -U analygen -d analygen -c "\dt bronze.*"

# Re-run just the failing model with full refresh
dbt run --select +failing_model_name --full-refresh
```

### Tests failing
```bash
dbt test --select test_type:singular -v  # Verbose singular test output
dbt test --store-failures               # Store failures to DB for inspection
```

## Airflow Issues

### DAG not appearing
```bash
docker exec analygen_airflow_scheduler airflow dags list
# If missing, check for Python import errors:
docker exec analygen_airflow_scheduler python /opt/airflow/dags/dbt_transformation_pipeline.py
```

### Task marked as failed but no error
```bash
# Get task logs
docker exec analygen_airflow_scheduler \
  airflow tasks logs dbt_transformation_pipeline run_dbt_staging 2024-01-15
```

## ML Issues

### Model file not found
```bash
ls ml/models/
# If empty, run training:
python ml/training/train_churn_model.py
python ml/training/train_fraud_model.py
```

### Drift monitor failing
```bash
# Check feature files exist
ls ml/features/artifacts/
# If empty, run feature engineering:
python ml/features/feature_engineering.py --mode all
```

## GenAI Issues

### Ollama not responding
```bash
curl http://localhost:11434/  # Should return "Ollama is running"
docker logs analygen_ollama --tail 50
```

### ChromaDB connection refused
```bash
curl http://localhost:8001/api/v1/heartbeat
docker logs analygen_chromadb --tail 50
```

### RAG returns empty results
```bash
# Check collection has documents
python -c "
import chromadb
col = chromadb.HttpClient(host='localhost', port=8001).get_collection('analygen_docs')
print(f'Collection has {col.count()} documents')
"
# If 0, re-embed:
python genai/embeddings/document_embedder.py --source docs/
python genai/embeddings/document_embedder.py --source dbt/models/
```

## API Issues

### /ml/churn/score returns 500
Check that model file exists and API has read access:
```bash
curl -X POST "http://localhost:8000/ml/churn/score?customer_id=test&days_since_last_order=30&order_count_90d=5&avg_order_value=40&category_diversity=2" -v
docker logs analygen_api --tail 50
```
