# Runs dbt on the same Docker network as MinIO, talking to it via the
# internal hostname "minio:9000" instead of the host's forwarded
# "localhost:9000" port. This sidesteps a known Docker Desktop / WSL2
# networking flakiness issue where many rapid sequential HTTP requests
# through the WSL2 port-forward intermittently get dropped — exactly the
# pattern DuckDB's httpfs extension produces when reading thousands of
# small per-batch JSON files from Bronze.
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /dbt

RUN pip install --no-cache-dir "dbt-core==1.7.4" "dbt-duckdb==1.7.1" "dbt-postgres==1.7.4" "protobuf<5"

# Project files are bind-mounted at runtime (see docker-compose.yml), so
# nothing is COPYed here — this image only needs the dbt binary installed.

ENTRYPOINT ["dbt"]
CMD ["--help"]