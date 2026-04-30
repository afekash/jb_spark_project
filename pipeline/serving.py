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
import redis
from pipeline import config

def total_revenue(d: str, h: int) -> float:
    """
    Stage 3: Fetches total revenue from Postgres.
    Budget: < 1 second.
    """
    # 1. Get connection details from config
    pg_params = config.postgres_kwargs()
    
    # 2. Establish connection
    conn = psycopg2.connect(**pg_params)
    cur = conn.cursor()
    
    # 3. Query the aggregated table
    query = """
        SELECT SUM(total_revenue) 
        FROM hourly_revenue 
        WHERE pickup_day = %s AND pickup_hour = %s
    """
    cur.execute(query, (d, h))
    result = cur.fetchone()
    
    cur.close()
    conn.close()
    
    # Return the sum, or 0.0 if no data found
    return float(result[0]) if result and result[0] is not None else 0.0

def avg_revenue(h: int) -> float:
    """
    Stage 4: Fetches the pre-computed average revenue from Redis.
    Budget: < 50ms.
    """
    # 1. Get Redis connection details
    r_params = config.redis_kwargs()
    r = redis.Redis(**r_params)
    
    # 2. Get the pre-computed average for the specific hour from Redis
    val = r.get(f"avg_rev_{h}")
    
    # 3. Return the value as float, or 0.0 if not found in cache
    return float(val) if val is not None else 0.0
