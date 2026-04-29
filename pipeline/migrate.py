"""Student-owned database migration.

Contract (do not rename the function or change the signature):

    migrate(pg_kwargs: dict) -> None

Called once before the ETL runs — from `pytest` (session setup) and from
`scripts/producer.py start`. Must be idempotent: running it twice in a row
must leave the schema in the same shape.

Implementation is free: plain SQL via psycopg2, alembic, or any migration
framework. The contract is purely the end state — after `migrate()` returns,
`run_etl` must be able to UPSERT per-(day, hour) revenue aggregates and
`total_revenue(d, h)` must return in ≤ 1s.

Redis has no schema, so it's not plumbed here — see `pipeline/reset.py` for
the wipe-side counterpart that touches both stores.
"""
from __future__ import annotations

import psycopg2
from pipeline import config

import psycopg2

def migrate(pg_kwargs: dict) -> None:
    # Establishing connection
    conn = psycopg2.connect(**pg_kwargs)
    cur = conn.cursor()

    # 1. Tracking table for Stage 2 (Incremental Ingest)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS processed_files (
            file_name TEXT PRIMARY KEY
        );
    """)

    # 2. Aggregation table for Stage 3 (Idempotent Analyst Store)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS hourly_revenue (
            pickup_day DATE,
            pickup_hour INTEGER,
            pickup_zone_id INTEGER,
            total_revenue NUMERIC,
            PRIMARY KEY (pickup_day, pickup_hour, pickup_zone_id)
        );
    """)

    # 3. Index for Stage 4 (Performance budget < 1s)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_revenue_day_hour 
        ON hourly_revenue (pickup_day, pickup_hour);
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("Migration: Tables created successfully.")