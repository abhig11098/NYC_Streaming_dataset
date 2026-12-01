"""
load_to_postgres.py — Silver (validated trips) → PostgreSQL warehouse fact table.

Demonstrates the Spark Structured Streaming foreachBatch() load pattern using
PostgreSQL COPY-based bulk loading (Stage 3 Task 3). Each micro-batch is
streamed from the Silver Parquet zone and written to taxi_dw.fact_trips via:
    COPY <batch> → TEMP staging table → INSERT ... ON CONFLICT (trip_key) DO NOTHING

COPY into a staging table + idempotent upsert is dramatically faster than row-by-row
JDBC INSERTs and is safe to re-run (at-least-once → exactly-once at the warehouse).

Run:  python load_to_postgres.py --profile v2
"""
from __future__ import annotations

import argparse
import io

from pyspark.sql import functions as F
from pyspark.sql import DataFrame

import config
from streaming_utils import get_logger, get_spark, pg_connect

log = get_logger("load->postgres")

FACT_TABLE = f"{config.DW_SCHEMA}.fact_trips"
FACT_COLS = ["trip_id", "trip_key", "vendor_id", "tpep_pickup_datetime",
             "tpep_dropoff_datetime", "passenger_count", "trip_distance",
             "pu_location_id", "do_location_id", "payment_type", "fare_amount",
             "tip_amount", "total_amount", "tip_pct"]

# Map Silver (canonical schema) column names → fact table column names.
SILVER_TO_FACT = {
    "trip_id": "trip_id", "trip_key": "trip_key", "VendorID": "vendor_id",
    "tpep_pickup_datetime": "tpep_pickup_datetime",
    "tpep_dropoff_datetime": "tpep_dropoff_datetime",
    "passenger_count": "passenger_count", "trip_distance": "trip_distance",
    "PULocationID": "pu_location_id", "DOLocationID": "do_location_id",
    "payment_type": "payment_type", "fare_amount": "fare_amount",
    "tip_amount": "tip_amount", "total_amount": "total_amount", "tip_pct": "tip_pct",
}


def copy_into_fact(pdf) -> int:
    """
    COPY a pandas DataFrame into a temp staging table, then upsert into fact_trips.

    TODO:
    - Return 0 immediately if the DataFrame is empty.
    - Open a PostgreSQL connection and create a TEMP TABLE _stg_fact with LIKE FACT_TABLE.
    - Write FACT_COLS to a StringIO buffer as CSV (no header, no index).
    - Use cur.copy_expert() to COPY the buffer into _stg_fact with FORMAT csv, NULL ''.
    - Execute an INSERT INTO fact_trips SELECT ... FROM _stg_fact
      ON CONFLICT (trip_key) DO NOTHING.
    - Commit, close the connection, and return cur.rowcount (rows actually inserted).
    """
    import io
    from psycopg2 import sql

    if pdf.empty:
        return 0
    pdf = pdf[FACT_COLS]

    conn = pg_connect()
    cur = None
    try:
        cur = conn.cursor()

        # 3. Create temporary staging table
        staging_query = sql.SQL(
            "CREATE TEMP TABLE _stg_fact (LIKE {})"
        ).format(
            sql.Identifier(*FACT_TABLE.split("."))
        )

        cur.execute(staging_query)

        # 4. Convert Pandas DataFrame into CSV buffer
        buffer = io.StringIO()

        pdf.to_csv(
            buffer,
            header=False,
            index=False,
            na_rep=""
        )

        buffer.seek(0)

        # 5. Bulk load records into staging table
        copy_query = sql.SQL(
            "COPY _stg_fact ({}) FROM STDIN WITH (FORMAT CSV, NULL '')"
        ).format(
            sql.SQL(", ").join(
                sql.Identifier(col) for col in FACT_COLS
            )
        )

        cur.copy_expert(
            copy_query.as_string(conn),
            buffer
        )

        # 6. Insert records into the final fact table
        #    Ignore records whose trip_key already exists
        insert_query = sql.SQL("""
            INSERT INTO {} ({})
            SELECT {}
            FROM _stg_fact
            ON CONFLICT ({}) DO NOTHING
        """).format(
            sql.Identifier(*FACT_TABLE.split(".")),
            sql.SQL(", ").join(
                sql.Identifier(col) for col in FACT_COLS
            ),
            sql.SQL(", ").join(
                sql.Identifier(col) for col in FACT_COLS
            ),
            sql.Identifier("trip_key")
        )

        cur.execute(insert_query)

        # 7. Capture actual inserted row count
        inserted_rows = cur.rowcount

        # 8. Commit transaction
        conn.commit()

        return inserted_rows

    except Exception:
        conn.rollback()
        raise

    finally:
        if cur is not None:
            cur.close()

        conn.close()



def make_foreachbatch():
    """
    Return a foreachBatch callback that loads each Silver micro-batch into fact_trips.

    TODO:
    - The inner function process(batch, batch_id) should:
        * Select Silver columns and rename them to fact table names using SILVER_TO_FACT.
        * Convert the Spark DataFrame to a pandas DataFrame with toPandas().
        * Cast integer columns (vendor_id, passenger_count, pu_location_id,
          do_location_id, payment_type) to pandas Int64 to avoid float notation in COPY.
        * Call copy_into_fact() and log how many rows were inserted vs duplicates skipped.
    - Return the inner process function.
    """
    log = get_logger(__name__)
    def process(batch: DataFrame, batch_id: int):

        # 1. Skip empty micro-batches
        if batch.isEmpty():
            log.info("Skipping empty batch: %s", batch_id)
            return

        # 2. Select Silver columns and rename them to fact table columns
        selected_columns = [
            F.col(silver_col).alias(fact_col)
            for silver_col, fact_col in SILVER_TO_FACT.items()
        ]

        fact_df = batch.select(*selected_columns)

        # 3. Convert Spark DataFrame to Pandas
        pdf = fact_df.toPandas()

        # 4. Cast integer columns to Pandas nullable Int64
        integer_columns = [
            "vendor_id",
            "passenger_count",
            "pu_location_id",
            "do_location_id",
            "payment_type"
        ]

        for column in integer_columns:
            if column in pdf.columns:
                pdf[column] = pdf[column].astype("Int64")

        # 5. Load records into PostgreSQL
        inserted_rows = copy_into_fact(pdf)

        # 6. Calculate duplicate records skipped
        duplicates_skipped = len(pdf) - inserted_rows

        log.info(
            "Batch %s completed: %s inserted, %s duplicates skipped",
            batch_id,
            inserted_rows,
            duplicates_skipped
        )

    # Return callback to Spark
    return process


def run(profile: str) -> None:
    """
    Stream the entire Silver layer into the PostgreSQL fact table via foreachBatch.

    TODO:
    - Create a SparkSession with get_spark(profile).
    - TRUNCATE fact_trips to start from a clean slate (the upsert keeps it idempotent
      within a single run).
    - Infer the Silver Parquet schema from the materialised Silver zone with spark.read.
    - Create a streaming reader over config.SILVER_DIR with the inferred schema and
      maxFilesPerTrigger from the profile.
    - Attach the make_foreachbatch() callback, set the checkpoint location to
      config.CHECKPOINT_DIR / "fact_load", trigger with once=True, and await termination.
    - After the stream completes, query the final row count in fact_trips and log it.
    """
    from psycopg2 import sql

    # 1. Initialize Spark and logger
    spark = get_spark(profile)
    log = get_logger(__name__)

    profile_settings = config.PROFILES[profile]

    try:
        # 2. Truncate fact table to start with a clean slate
        conn = pg_connect()
        cur = None

        try:
            cur = conn.cursor()

            cur.execute(
                sql.SQL("TRUNCATE TABLE {}").format(
                    sql.Identifier(*FACT_TABLE.split("."))
                )
            )

            conn.commit()
            log.info("Truncated PostgreSQL table: %s", FACT_TABLE)

        except Exception:
            conn.rollback()
            raise

        finally:
            if cur is not None:
                cur.close()
            conn.close()

        # 3. Infer schema from existing Silver Parquet files
        silver_schema = (
            spark.read
            .format("parquet")
            .load(str(config.SILVER_DIR))
            .schema
        )

        log.info("Successfully inferred Silver Parquet schema")

        # 4. Create streaming reader over Silver
        silver_stream = (
            spark.readStream
            .format("parquet")
            .schema(silver_schema)
            .option(
                "maxFilesPerTrigger",
                profile_settings["max_files_per_trigger"]
            )
            .load(str(config.SILVER_DIR))
        )

        # 5. Create checkpoint directory
        checkpoint_dir = config.CHECKPOINT_DIR / "fact_load"
        checkpoint_dir.mkdir(parents=True, exist_ok=True)

        # 6. Attach foreachBatch callback
        process_batch = make_foreachbatch()

        query = (
            silver_stream.writeStream
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                str(checkpoint_dir)
            )
            .trigger(availableNow=True)
            .queryName("silver_to_fact_trips")
            .start()
        )

        # 7. Wait for streaming query to finish
        query.awaitTermination()

        log.info("Silver → PostgreSQL fact loading completed")

        # 8. Verify final PostgreSQL row count
        conn = pg_connect()
        cur = None

        try:
            cur = conn.cursor()

            cur.execute(
                sql.SQL("SELECT COUNT(*) FROM {}").format(
                    sql.Identifier(*FACT_TABLE.split("."))
                )
            )

            final_count = cur.fetchone()[0]

            log.info(
                "Final record count in %s: %s",
                FACT_TABLE,
                final_count
            )

        finally:
            if cur is not None:
                cur.close()
            conn.close()

    finally:
        spark.stop()

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default=config.ACTIVE_PROFILE, choices=["v1", "v2"])
    a = ap.parse_args()
    run(a.profile)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
