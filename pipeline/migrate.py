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




def migrate(pg_kwargs: dict) -> None:
    """
    Initializes the database schema for the taxi pipeline.
    This function is idempotent: running it multiple times will not produce errors or duplicates.
    """
    # Establishing connection to the Postgres container
    conn = psycopg2.connect(**pg_kwargs)
    cur = conn.cursor()

    # --- Stage 2: Incremental Ingest Tracking ---
    # This table stores the names of files already processed to avoid duplicates.
    cur.execute("""
        CREATE TABLE IF NOT EXISTS processed_files (
            file_name TEXT PRIMARY KEY
        );
    """)

    # --- Stage 3: Analyst Store (Aggregated Data) ---
    # We use a composite Primary Key (day, hour, zone) to ensure Idempotency.
    # If the same batch is replayed, the data will not be duplicated.
    cur.execute("""
        CREATE TABLE IF NOT EXISTS hourly_revenue (
            pickup_day DATE,
            pickup_hour INTEGER,
            pickup_zone_id INTEGER,
            total_revenue NUMERIC,
            PRIMARY KEY (pickup_day, pickup_hour, pickup_zone_id)
        );
    """)

    # --- Stage 4: Performance Indexing ---
    # Creating an index on day and hour to keep total_revenue queries under 1 second.
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_revenue_day_hour 
        ON hourly_revenue (pickup_day, pickup_hour);
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("Migration: Database schema is ready.")