"""
Analygen SmartCity Intelligence Platform
========================================
DAG: Multi-Domain Producers Pipeline
-----------------------------------------
order_producer.py's data flows in via bronze_ingestion_pipeline.py.
This DAG drives the other 5 topics (payments, rider GPS, mobile money,
clickstream, weather) through kafka/producers/multi_topic_producer.py in
historical/backfill mode — i.e. it generates "yesterday's" synthetic events
and publishes them to Kafka, where bronze_consumer.py picks them up exactly
like real production traffic would.

Why a DAG instead of always running the streaming producer continuously?
Both modes exist and matter for different things:
- The continuous streaming producer (`multi_topic_producer.py streaming`,
  wired into docker-compose as the `event-producers` service) is what
  makes the platform *feel* live in a demo.
- This DAG is what guarantees a complete, gap-free day of data lands every
  day even if the long-running streaming container restarts, falls behind,
  or wasn't running yet — the same "batch backstops streaming" pattern
  used in real event-driven warehouses.

Each domain runs as an independent task so one slow/failing domain
(e.g. weather, which is tiny) doesn't block the others.
"""

from datetime import timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-platform-team",
    "depends_on_past": False,
    "email": ["data-alerts@analygen.gh"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=45),
    "sla": timedelta(hours=1),
}


def on_failure_callback(context):
    ti = context["task_instance"]
    logger.error(f"Producer task failed: {ti.task_id} | DAG: {ti.dag_id}")


def produce_domain(domain: str, **context):
    """
    Backfill exactly one day (the DAG's data interval) of events for one
    domain straight to Kafka. Mirrors run_historical() in
    kafka/producers/multi_topic_producer.py but scoped to a single day so
    each Airflow run produces one day of data, not a rolling re-backfill.
    """
    import os
    from datetime import datetime
    from kafka.producers.order_producer import AnalygenKafkaProducer
    from kafka.producers.multi_topic_producer import DOMAIN_TOPIC_MAP
    from data_generator.events.multi_domain_generator import (
        MultiDomainEventGenerator, generate_historical_domain_batch,
    )

    data_interval_start = context["data_interval_start"]
    start_date = data_interval_start.replace(hour=0, minute=0, second=0, microsecond=0)
    end_date = start_date + timedelta(days=1)

    gen = MultiDomainEventGenerator()
    gen.initialize(n_customers=10_000, n_merchants=1_000, n_riders=500)

    producer = AnalygenKafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    )
    topic, key_field = DOMAIN_TOPIC_MAP[domain]

    count = 0
    for event in generate_historical_domain_batch(
        gen, domain,
        start_date=start_date.to_pydatetime() if hasattr(start_date, "to_pydatetime") else start_date,
        end_date=end_date.to_pydatetime() if hasattr(end_date, "to_pydatetime") else end_date,
        events_per_day=12_000,
    ):
        event_dict = event.dict()
        producer.send_event(topic, event_dict, key=event_dict.get(key_field) or event_dict.get("event_id"))
        count += 1
        if count % 5000 == 0:
            producer.flush()

    producer.flush()
    logger.info(f"Produced {count:,} {domain} events for {start_date.date()} -> {topic}")
    context["task_instance"].xcom_push(key="events_produced", value=count)
    return {"domain": domain, "events_produced": count}


def summarize_run(**context):
    ti = context["task_instance"]
    domains = ["payments", "riders_gps", "mobile_money", "clickstream", "weather"]
    total = 0
    for domain in domains:
        count = ti.xcom_pull(task_ids=f"produce_domains.produce_{domain}", key="events_produced") or 0
        total += count
    logger.info(f"Multi-domain production run complete: {total:,} total events across {len(domains)} domains")
    return {"total_events_produced": total}


with DAG(
    dag_id="multi_domain_producers_pipeline",
    description="Daily backfill of payments/rider-gps/mobile-money/clickstream/weather into Kafka",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="0 1 * * *",  # 1 AM daily — completes before bronze_ingestion_pipeline's 2 AM run
    catchup=False,
    max_active_runs=1,
    tags=["producers", "kafka", "backfill"],
    on_failure_callback=on_failure_callback,
    doc_md="""
## Multi-Domain Producers Pipeline

**Owner**: Data Platform Team
**Downstream**: `bronze_ingestion_pipeline` (consumes what this DAG produces)
**SLA**: 1 hour

### What this DAG does
Backfills one day of synthetic events for the 5 non-order domains directly
into their Kafka topics, as a batch backstop to the continuous streaming
producer (`event-producers` docker-compose service).

### Topics produced
- `payments.v1.ghana`
- `riders.gps.v1.ghana`
- `mobile_money.v1.ghana`
- `clickstream.v1.ghana`
- `weather.v1.ghana`
""",
) as dag:

    with TaskGroup("produce_domains", tooltip="One task per non-order domain, run in parallel") as produce_group:
        for domain in ["payments", "riders_gps", "mobile_money", "clickstream", "weather"]:
            PythonOperator(
                task_id=f"produce_{domain}",
                python_callable=produce_domain,
                op_kwargs={"domain": domain},
            )

    summarize = PythonOperator(
        task_id="summarize_run",
        python_callable=summarize_run,
        trigger_rule="all_done",  # summarize even if one domain failed — partial data still matters
    )

    done = EmptyOperator(task_id="multi_domain_production_complete")

    produce_group >> summarize >> done
