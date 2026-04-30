"""ETL pipeline — the write side of the lab.

Contract (called by the scheduler and the stage tests):

    run_etl(spark_session, input_file_dir, connections) -> None

`connections` is a dict with keys `paths`, `postgres`, `redis` — see
`pipeline/config.py` for how the scheduler and tests assemble it.

Prerequisite: `pipeline.migrate.migrate` has already prepared the analyst
store — this function assumes the schema is in place.

Invariants the stage tests enforce:
  - Incremental (stage 2): calling `run_etl` a second time over the same
    state must be a no-op — the tests drop new files between calls and
    expect only the new rows to be processed.
  - Idempotent (stage 3): the per-(day, hour) aggregate that the analyst
    query reads must match the ground truth computed directly from the
    parquet input, regardless of how many batches it arrived in.
  - Latency (stage 4): the two consumer queries in `pipeline.serving`
    must stay fast after this function returns — see the budgets in the
    stage-4 lesson.

See `stages/02-incremental-ingest/`, `stages/03-etl-analyst-store/`, and
`stages/04-backend-serving/` for the requirements that drive this module.
"""

import os
import shutil
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import redis



def run_etl(spark: SparkSession, landing_dir: str, connections: dict):
    """
    Core ETL function:
    1. Detects new files (Incrementality).
    2. Processes data with Spark (Aggregation).
    3. Writes to Postgres (Idempotency).
    4. Updates Redis cache (Latency/Serving).
    """
    pg_params = connections['postgres']
    r_params = connections['redis']
    
    # Path configuration from the connections dictionary
    archive_dir = connections['paths']['archive']
    
    # --- STEP 1: Incrementality (Check processed files) ---
    conn = psycopg2.connect(**pg_params)
    cur = conn.cursor()
    cur.execute("SELECT file_name FROM processed_files")
    processed_files = {row[0] for row in cur.fetchall()}
    
    # Filter files in landing that haven't been processed yet
    all_files = [f for f in os.listdir(landing_dir) if f.endswith('.parquet')]
    files_to_process = [f for f in all_files if f not in processed_files]

    if not files_to_process:
        print("No new files to process.")
        return

    for file_name in sorted(files_to_process):
        print(f"Starting Spark processing for: {file_name}")
        file_path = os.path.join(landing_dir, file_name)
        
        try:
            # --- STEP 2: Spark Processing & Aggregation ---
            df = spark.read.parquet(file_path)
            
            # Grouping by day, hour, and zone to reduce data volume
            aggregated_df = df.withColumn("pickup_day", F.to_date("tpep_pickup_datetime")) \
                              .withColumn("pickup_hour", F.hour("tpep_pickup_datetime")) \
                              .groupBy("pickup_day", "pickup_hour", "PULocationID") \
                              .agg(F.sum("total_amount").alias("total_revenue")) \
                              .withColumnRenamed("PULocationID", "pickup_zone_id")

            # --- STEP 3: Idempotent Write to Postgres ---
            # We use 'append' mode because the Primary Key in Postgres protects us from duplicates
          
            jdbc_url = pg_params.get('url', 'jdbc:postgresql://spark-postgres:5432/taxi')
            db_password = pg_params.get('password', 'jb_pass')

            aggregated_df.write \
                .format("jdbc") \
                .option("url", jdbc_url) \
                .option("dbtable", "hourly_revenue") \
                .option("user", pg_params['user']) \
                .option("password", db_password) \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            
            # If we reached this point, the write was successful.

            # --- STEP 4: Metadata Update & Archiving ---
            cur.execute("INSERT INTO processed_files (file_name) VALUES (%s)", (file_name,))
            conn.commit()
            
            # Move file to archive to clean the landing zone
            shutil.move(file_path, os.path.join(archive_dir, file_name))
            print(f"Successfully processed and archived: {file_name}")

        except Exception as e:
            conn.rollback()
            print(f"Error processing {file_name}: {e}")

    # --- STEP 5: Serving Layer Update (Stage 4 - Redis) ---
    # After processing all files, we refresh the Redis cache with the latest averages.
    print("Refreshing Redis cache with hourly averages...")
    cur.execute("SELECT pickup_hour, AVG(total_revenue) FROM hourly_revenue GROUP BY pickup_hour")
    averages = cur.fetchall()
    
    r = redis.Redis(**r_params)
    for hour, avg_val in averages:
        # Store pre-computed result in Redis for sub-50ms latency
        r.set(f"avg_rev_{hour}", float(avg_val))
    
    cur.close()
    conn.close()
    print("ETL Cycle Finished.")