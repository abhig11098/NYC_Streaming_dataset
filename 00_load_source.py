"""
00_load_source.py — seed the operational source database.

Reads the real NYC TLC Yellow Taxi parquet, takes a ~200 MB slice, computes the
deterministic business key, and bulk-loads it into taxi_src.trips via COPY. Also
loads the 265-row taxi-zone dimension. This simulates the "source system" that the
streaming pipeline will later extract from incrementally.

Idempotent: it TRUNCATEs the source tables first, so re-running gives a clean slate.
"""
from __future__ import annotations

import csv
import io
import sys
import time

import pandas as pd

import config
from streaming_utils import get_logger, pg_connect, trip_business_key

log = get_logger("load_source")

# Map the raw TLC column names → our snake_case source columns.
COLMAP = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "tpep_pickup_datetime",
    "tpep_dropoff_datetime": "tpep_dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "ratecode_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
}
# Some monthly files name the column "airport_fee" (lower) — accept either.
COLMAP_ALT = {"airport_fee": "airport_fee"}

COPY_COLUMNS = ["trip_key", "vendor_id", "tpep_pickup_datetime", "tpep_dropoff_datetime",
                "passenger_count", "trip_distance", "ratecode_id", "store_and_fwd_flag",
                "pu_location_id", "do_location_id", "payment_type", "fare_amount",
                "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
                "total_amount", "congestion_surcharge", "airport_fee"]


def ensure_database() -> None:
    """
    Create the taxi_stream database if it does not already exist.

    TODO:
    - Connect to the default "postgres" database using pg_connect(dbname="postgres").
    - Set autocommit=True on the connection.
    - Check pg_database for the target database name (from config.PG["dbname"]).
    - If it does not exist, issue a CREATE DATABASE statement using a parameterised
      psycopg2.sql.SQL identifier to avoid SQL injection.
    - Log the outcome and close the connection.
    """
    from psycopg2 import sql

    target_db = config.PG["dbname"]
    conn = pg_connect(dbname="postgres")

    try:
        conn.autocommit = True

        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s",
                (target_db,)
            )

            exists = cur.fetchone()

            if exists:
                log.info(f"Database '{target_db}' already exists.")
            else:
                # Using Identifier to safely handle the database name
                create_query = sql.SQL(
                    "CREATE DATABASE {}"
                ).format(sql.Identifier(target_db))

                cur.execute(create_query)

                log.info(f"Database '{target_db}' created successfully.")

    finally:
        conn.close()

def apply_setup_sql() -> None:
    """
    Execute setup.sql against the target database to create all schemas and tables.

    TODO:
    - Read the contents of config.BASE_DIR / "setup.sql".
    - Open a connection using pg_connect() and set autocommit=True.
    - Execute the full SQL text in a single cursor.execute() call.
    - Close the connection and log that setup.sql was applied.
    """
    setup_file = config.BASE_DIR / "setup.sql"
    sql_query = setup_file.read_text(encoding="utf-8")
    conn = pg_connect()

    try:
        # Enabling autocommit
        conn.autocommit = True

        # Step 4: Execute the complete SQL script
        with conn.cursor() as cur:
            cur.execute(sql_query)

        log.info("setup.sql applied successfully.")

    finally:
        # Closing the database connection
        conn.close()


def load_zones() -> int:
    """
    Load the 265-row taxi zone dimension into taxi_src.zones via COPY.

    TODO:
    - Read config.ZONE_LOOKUP_CSV into a DataFrame; strip whitespace from column names.
    - Rename columns to: location_id, borough, zone, service_zone.
    - Open a connection, TRUNCATE config.ZONE_TABLE, then COPY the DataFrame using
      a StringIO buffer and cur.copy_expert().
    - Commit, close, log the row count, and return it.
    """
    df = pd.read_csv(config.ZONE_LOOKUP_CSV)

    #Stripping whitespace from col names
    df.columns = df.columns.str.strip()

  #Rename cols
    df = df.rename(columns={
        "LocationID": "location_id",
        "Borough": "borough",
        "Zone": "zone",
        "service_zone": "service_zone"
    })

    columns = ["location_id", "borough", "zone", "service_zone"]
    df = df[columns]

    buffer = io.StringIO()

    df.to_csv(
        buffer,
        index=False,
        header=False,
        na_rep="\\N",
        quoting=csv.QUOTE_MINIMAL
    )

    # Resetting buffer position to the beginning
    buffer.seek(0)

    #Connecting to PostgreSQL
    conn = pg_connect()

    try:
        with conn.cursor() as cur:

            #  Remove existing zone records
            cur.execute(f"TRUNCATE TABLE {config.ZONE_TABLE}")

            # Bulk loading DataFrame into PostgreSQL
            copy_query = f"""
                COPY {config.ZONE_TABLE}
                ({', '.join(columns)})
                FROM STDIN
                WITH (FORMAT CSV, NULL '\\N')
            """

            cur.copy_expert(copy_query, buffer)

        # Commit successful transaction
        conn.commit()

        # Getting number of loaded records
        row_count = len(df)

        log.info(f"Successfully loaded {row_count} taxi zones.")

        return row_count

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()

def load_trips() -> int:
    """
    Bulk-load the NYC TLC trip records into taxi_src.trips via COPY.

    TODO:
    - Read config.RAW_PARQUET into a DataFrame and take the first
      config.SOURCE_ROW_LIMIT rows.
    - Normalise the airport_fee column name (the raw file may use "Airport_fee").
    - Rename all columns using COLMAP to match the source schema snake_case names.
    - Cast integer columns (vendor_id, passenger_count, ratecode_id,
      pu_location_id, do_location_id, payment_type) to pandas Int64 to avoid
      float notation (e.g. "1.0") in the COPY output.
    - Compute the deterministic trip_key by building a pipe-delimited string from
      vendor_id, tpep_pickup_datetime, pu_location_id, do_location_id,
      total_amount, and fare_amount, then taking the MD5 hex digest of each.
    - Select only COPY_COLUMNS, then TRUNCATE config.SRC_TABLE RESTART IDENTITY.
    - COPY the DataFrame into the table using a StringIO buffer and copy_expert().
    - Commit, query the final row count and table size, log both, and return the count.
    """
    df = pd.read_parquet(config.RAW_PARQUET)
    df = df.head(config.SOURCE_ROW_LIMIT).copy()
    if "Airport_fee" in df.columns:
        df = df.rename(columns={"Airport_fee": "airport_fee"})


    df = df.rename(columns=COLMAP)

    integer_columns = [
        "vendor_id",
        "passenger_count",
        "ratecode_id",
        "pu_location_id",
        "do_location_id",
        "payment_type",
    ]
    for column in integer_columns:
        df[column] = pd.to_numeric(
            df[column], errors="coerce"
        ).astype("Int64")

    df["trip_key"] = df.apply(
        lambda row: trip_business_key(
            row["vendor_id"],
            row["tpep_pickup_datetime"],
            row["pu_location_id"],
            row["do_location_id"],
            row["total_amount"],
            row["fare_amount"],
        ),
        axis=1
    )

    df = df[COPY_COLUMNS]

    buffer = io.StringIO()

    df.to_csv(
        buffer,
        index=False,
        header=False,
        na_rep="\\N",
        quoting=csv.QUOTE_MINIMAL
    )

    buffer.seek(0)
    conn = pg_connect()
    try:
        with conn.cursor() as cur:

            #Clearing existing records and reset identity sequence
            cur.execute(
                f"TRUNCATE TABLE {config.SRC_TABLE} RESTART IDENTITY"
            )

            # Bulk-load records using PostgreSQL COPY
            copy_query = f"""
                COPY {config.SRC_TABLE} ({', '.join(COPY_COLUMNS)})
                FROM STDIN
                WITH (FORMAT CSV, NULL '\\N')
            """

            cur.copy_expert(copy_query, buffer)

        # Commit the transaction
        conn.commit()

        with conn.cursor() as cur:

            # Step 12: Get final row count
            cur.execute(
                f"SELECT COUNT(*) FROM {config.SRC_TABLE}"
            )
            row_count = cur.fetchone()[0]

            # Step 13: Get total table size
            cur.execute(
                """
                SELECT pg_size_pretty(
                    pg_total_relation_size(%s::regclass)
                )
                """,
                (config.SRC_TABLE,)
            )
            table_size = cur.fetchone()[0]

        log.info(
            f"Loaded {row_count:,} trips successfully. "
            f"Table size: {table_size}"
        )

        return row_count

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()



def main() -> int:
    ensure_database()
    apply_setup_sql()
    z = load_zones()
    n = load_trips()
    log.info(f"SOURCE READY — {n:,} trips + {z} zones")
    return 0


if __name__ == "__main__":
    sys.exit(main())
