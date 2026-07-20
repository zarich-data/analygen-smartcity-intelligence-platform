"""
Analygen SmartCity Intelligence Platform
==========================================
DuckDB -> Postgres Sync
--------------------------
Copies the finished silver/gold/reference tables that dbt built in
analygen.duckdb into real Postgres, so BI tools (Grafana, Metabase) that
only know how to query Postgres can see them.

Why this exists: dbt's actual bronze->staging->marts transformation reads
directly from MinIO via DuckDB's httpfs extension (see profiles.yml's
`external_location` config) — a capability Postgres doesn't have built in.
Re-running the whole pipeline natively against Postgres would require a
real S3 foreign-data-wrapper or a separate ingestion job that doesn't exist
in this project. Since DuckDB already does the real transformation work
correctly, the simplest correct bridge is: build in DuckDB (as usual), then
copy just the finished output tables into Postgres with DuckDB's own
`postgres` extension.

Run this any time after `dbt run` (dev/duckdb target) to refresh what
Grafana/Metabase see:

    docker compose run --rm --entrypoint python dbt sync_to_postgres.py
"""

import os
import sys

import duckdb

DUCKDB_PATH = "/dbt/analygen.duckdb"
SCHEMAS_TO_SYNC = ["silver", "gold", "reference"]


def main():
    if not os.path.exists(DUCKDB_PATH):
        print(f"ERROR: {DUCKDB_PATH} not found. Run `dbt run` first.", file=sys.stderr)
        sys.exit(1)

    pg_host = os.environ.get("POSTGRES_HOST", "postgres")
    pg_db = os.environ["POSTGRES_DB"]
    pg_user = os.environ["POSTGRES_USER"]
    pg_password = os.environ["POSTGRES_PASSWORD"]

    con = duckdb.connect(DUCKDB_PATH)

    print("Installing/loading DuckDB postgres extension...")
    con.execute("INSTALL postgres")
    con.execute("LOAD postgres")

    pg_conn_str = (
        f"dbname={pg_db} user={pg_user} password={pg_password} "
        f"host={pg_host} port=5432"
    )
    print(f"Attaching to Postgres at {pg_host}...")
    con.execute(f"ATTACH '{pg_conn_str}' AS pg (TYPE postgres)")

    total_synced = 0

    for schema in SCHEMAS_TO_SYNC:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS pg.{schema}")

        # Scoped to duckdb_tables() (not information_schema) so this only
        # sees tables in the local analygen.duckdb catalog — once Postgres
        # is ATTACHed, information_schema.tables blends results from BOTH
        # catalogs, causing every table to sync twice and picking up
        # unrelated pre-existing Postgres tables (e.g. from init.sql).
        tables = con.execute(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE database_name = 'analygen' AND schema_name = ?",
            [schema],
        ).fetchall()

        if not tables:
            print(f"  (no tables found in schema '{schema}', skipping)")
            continue

        for (table_name,) in tables:
            print(f"  Syncing {schema}.{table_name} ...", end=" ")
            try:
                con.execute(
                    f'CREATE OR REPLACE TABLE pg.{schema}."{table_name}" AS '
                    f'SELECT * FROM {schema}."{table_name}"'
                )
                row_count = con.execute(
                    f'SELECT COUNT(*) FROM pg.{schema}."{table_name}"'
                ).fetchone()[0]
                print(f"{row_count:,} rows")
                total_synced += 1
            except Exception as e:
                print(f"SKIPPED ({e})")

    print(f"\nSync complete. {total_synced} tables copied into Postgres.")


if __name__ == "__main__":
    main()