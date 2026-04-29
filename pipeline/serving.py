"""Serving layer — the two read-side functions the tests and consumers call.

    total_revenue(d: str, h: int) -> float   # analyst query
    avg_revenue(h: int) -> float             # backend query

Both are expected to be fast — the stage-4 lesson spells out the budgets
and the split between the analyst store and the backend cache.

Config is read from `pipeline.config` so callers stay arg-less; tests set
env vars via fixtures.
"""
from __future__ import annotations


import psycopg2
from pipeline import config

def total_revenue(d: str, h: int) -> float:
    # 1. Get connection details from config
    pg_params = config.postgres_kwargs()
    
    # 2. Establish connection
    conn = psycopg2.connect(**pg_params)
    cur = conn.cursor()
    
    # 3. Query the aggregated table
    # The WHERE clause uses the index we created in migrate.py for <1s performance
    query = """
        SELECT SUM(total_revenue) 
        FROM hourly_revenue 
        WHERE pickup_day = %s AND pickup_hour = %s
    """
    cur.execute(query, (d, h))
    result = cur.fetchone()
    
    cur.close()
    conn.close()

    # 4. Return float result (or 0.0 if None)
    return float(result[0]) if result and result[0] is not None else 0.0


def avg_revenue(h: int) -> float:
    raise NotImplementedError("Stage 4: implement avg_revenue — see stages/04-backend-serving/")
