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

def run_etl(spark_session: SparkSession, input_file_dir: str, connections: dict) -> None:
    """
    Main ETL function designed for Stage 2 (Incrementality) and Stage 3 (Idempotency).
    - Checks for new files using a metadata table in Postgres.
    - Aggregates taxi data using Spark.
    - Ensures data is only processed once.
    """
    
    # --- STEP 1: INITIAL FILE DISCOVERY ---
    # Get database connection parameters from the config dictionary
    pg_params = connections["postgres"]
    
    # Open a short-lived connection to fetch the list of already processed files
    conn = psycopg2.connect(**pg_params)
    cur = conn.cursor()
    
    # List all Parquet files currently waiting in the landing directory
    files_on_disk = {f for f in os.listdir(input_file_dir) if f.endswith('.parquet')}
    
    # Ensure the tracking table exists (Safety check)
    cur.execute("CREATE TABLE IF NOT EXISTS processed_files (file_name TEXT PRIMARY KEY);")
    
    # Fetch filenames that have been successfully processed in previous runs
    cur.execute("SELECT file_name FROM processed_files")
    already_processed = {row[0] for row in cur.fetchall()}
    
    # Close connection immediately to release locks before Spark starts its work
    cur.close()
    conn.close()

    # Determine which files are new (Disk minus Database)
    new_files = sorted(list(files_on_disk - already_processed))

    # Requirement for Stage 2: If no new files, exit without doing anything (No-op)
    if not new_files:
        print("Incremental Check: No new files to process. Skipping ETL cycle.")
        return

    # --- STEP 2: SPARK PROCESSING LOOP ---
    for file_name in new_files:
        print(f"Starting Spark processing for: {file_name}")
        file_path = os.path.join(input_file_dir, file_name)
        
        # Read the raw Parquet file into a Spark DataFrame
        df = spark_session.read.parquet(file_path)

        # Transformation Logic:
        # 1. Extract Date and Hour from the pickup timestamp
        # 2. Group by Day, Hour, and Zone
        # 3. Sum the total_amount to get revenue
        res_df = df.withColumn("pickup_hour", F.hour("tpep_pickup_datetime")) \
                   .withColumn("pickup_day", F.to_date("tpep_pickup_datetime")) \
                   .groupBy(
                       F.col("pickup_day"), 
                       F.col("pickup_hour"), 
                       F.col("PULocationID").alias("pickup_zone_id")
                   ) \
                   .agg(F.sum("total_amount").alias("total_revenue"))

        # Write the aggregated results to the Postgres 'hourly_revenue' table
        # We use mode("append") because the Primary Key in the DB handles idempotency
        res_df.write \
            .format("jdbc") \
            .options(**connections["postgres_jdbc"]) \
            .option("dbtable", "hourly_revenue") \
            .mode("append") \
            .save()

        # --- STEP 3: METADATA UPDATE & ARCHIVING ---
        # Re-open connection to update the 'processed_files' log and move the file
        conn = psycopg2.connect(**pg_params)
        cur = conn.cursor()
        
        try:
            # Mark the file as 'Processed' in the database
            cur.execute("INSERT INTO processed_files (file_name) VALUES (%s)", (file_name,))
            
            # Move the physical file to the archive directory to keep 'landing' clean
            archive_dir = connections['paths']['archive']
            if not os.path.exists(archive_dir):
                os.makedirs(archive_dir)
            
            shutil.move(file_path, os.path.join(archive_dir, file_name))
            
            # Commit the transaction (File move + Database record)
            conn.commit()
            print(f"Successfully processed and archived: {file_name}")
            
        except Exception as e:
            # If something goes wrong, rollback the DB changes
            print(f"Error during finalization for {file_name}: {e}")
            conn.rollback()
        finally:
            cur.close()
            conn.close()

    print(f"ETL Cycle Finished: {len(new_files)} total files processed.")