"""
spark_silver_to_gold.py — Silver → Gold curation + load into PostgreSQL.

Runs as a Structured Streaming job over the Silver Parquet zone using foreachBatch().
Inside each micro-batch it:
  1. broadcast-joins the 265-row taxi-zone dimension (small lookup → broadcast join)
  2. builds three business-ready Gold datasets (borough-hourly, zone-flows, payment-daily)
  3. writes each Gold dataset as partitioned/curated Parquet
  4. bulk-loads each into the taxi_dw warehouse via COPY into a temp table + ON CONFLICT
     upsert — i.e. PostgreSQL COPY-based loading driven by foreachBatch (idempotent).

Run:  python spark_silver_to_gold.py --profile v2
"""
from __future__ import annotations

import argparse
import io



from pyspark.sql import functions as F
from pyspark.sql import DataFrame
import pandas as pd
import config
from streaming_utils import get_logger, get_spark, pg_connect
from pyspark import StorageLevel

PG_COPY_CHUNK_ROWS = 5000
# PostgreSQL audit table for batch-level idempotency
AUDIT_TABLE = f"{config.DW_SCHEMA}.gold_batch_audit"

log = get_logger("silver->gold")

PAYMENT_LABELS = {1: "Credit card", 2: "Cash", 3: "No charge",
                  4: "Dispute", 5: "Unknown", 6: "Voided trip"}

# Metadata for each Gold table: target PostgreSQL table, columns to load, primary key.
GOLD_TABLES = {
    "gold_borough_hourly": {
        "table": f"{config.DW_SCHEMA}.gold_borough_hourly",
        "cols": ["pickup_borough", "window_start", "trips", "total_revenue",
                 "avg_fare", "avg_distance", "avg_tip_pct"],
        "pk": ["pickup_borough", "window_start"],
    },
    "gold_zone_flows": {
        "table": f"{config.DW_SCHEMA}.gold_zone_flows",
        "cols": ["pickup_zone", "dropoff_zone", "trips", "avg_fare", "avg_distance"],
        "pk": ["pickup_zone", "dropoff_zone"],
    },
    "gold_payment_daily": {
        "table": f"{config.DW_SCHEMA}.gold_payment_daily",
        "cols": ["trip_date", "payment_type", "payment_label", "trips", "total_revenue"],
        "pk": ["trip_date", "payment_type"],
    },
}


def load_gold_batch(
    gold_dfs: dict[str, DataFrame],
    batch_id: int,
    checkpoint_key: str
) -> dict[str, int]:
    """
    Load all Gold DataFrames atomically into PostgreSQL.

    A retry of the same (checkpoint_key, batch_id)
    is skipped using the audit table.
    """

    from psycopg2 import sql

    conn = pg_connect()
    cur = None

    loaded_counts: dict[str, int] = {}

    try:
        cur = conn.cursor()

        # --------------------------------------------------
        # 1. CREATE AUDIT TABLE IF NOT EXISTS
        # --------------------------------------------------

        audit_ident = _qualified_identifier(AUDIT_TABLE)

        cur.execute(
            sql.SQL(
                """
                CREATE TABLE IF NOT EXISTS {} (
                    checkpoint_key TEXT NOT NULL,
                    batch_id BIGINT NOT NULL,
                    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (checkpoint_key, batch_id)
                )
                """
            ).format(audit_ident)
        )

        # --------------------------------------------------
        # 2. REGISTER CURRENT BATCH
        # --------------------------------------------------

        cur.execute(
            sql.SQL(
                """
                INSERT INTO {} (
                    checkpoint_key,
                    batch_id
                )
                VALUES (%s, %s)

                ON CONFLICT (checkpoint_key, batch_id)
                DO NOTHING

                RETURNING batch_id
                """
            ).format(audit_ident),
            (checkpoint_key, int(batch_id))
        )

        audit_result = cur.fetchone()

        # --------------------------------------------------
        # 3. SKIP ALREADY PROCESSED BATCH
        # --------------------------------------------------

        if audit_result is None:

            log.info(
                "Batch %s already processed for checkpoint %s. "
                "Skipping duplicate load.",
                batch_id,
                checkpoint_key
            )

            conn.rollback()

            return {}

        log.info(
            "Registered Gold batch %s in audit table",
            batch_id
        )

        # --------------------------------------------------
        # 4. PROCESS EACH GOLD DATASET
        # --------------------------------------------------

        for name, gold_df in gold_dfs.items():

            spec = GOLD_TABLES[name]

            log.info(
                "Loading Gold dataset: %s",
                name
            )

            records = []
            processed_rows = 0

            # --------------------------------------------------
            # 5. ITERATE THROUGH SPARK ROWS
            # --------------------------------------------------

            iterator = gold_df.toLocalIterator(
                prefetchPartitions=False
            )

            for row in iterator:

                records.append(
                    row.asDict(recursive=True)
                )

                # --------------------------------------------------
                # 6. PROCESS WHEN CHUNK LIMIT IS REACHED
                # --------------------------------------------------

                if len(records) >= PG_COPY_CHUNK_ROWS:

                    pdf = pd.DataFrame.from_records(
                        records,
                        columns=spec["cols"]
                    )

                    affected_rows = copy_upsert_chunk(
                        pdf=pdf,
                        spec=spec,
                        conn=conn,
                        cur=cur
                    )

                    processed_rows += affected_rows

                    records.clear()
                    del pdf

                    log.info(
                        "%s | Batch %s | Processed %s rows",
                        name,
                        batch_id,
                        processed_rows
                    )

            # --------------------------------------------------
            # 7. PROCESS REMAINING RECORDS
            # --------------------------------------------------

            if records:

                pdf = pd.DataFrame.from_records(
                    records,
                    columns=spec["cols"]
                )

                affected_rows = copy_upsert_chunk(
                    pdf=pdf,
                    spec=spec,
                    conn=conn,
                    cur=cur
                )

                processed_rows += affected_rows

                records.clear()
                del pdf

            loaded_counts[name] = processed_rows

            log.info(
                "Completed %s | Batch %s | Affected rows: %s",
                name,
                batch_id,
                processed_rows
            )

        # --------------------------------------------------
        # 8. COMMIT ALL GOLD DATASETS AND AUDIT RECORD
        # --------------------------------------------------

        conn.commit()

        log.info(
            "Successfully committed Gold batch %s",
            batch_id
        )

        return loaded_counts

    except Exception:

        # Any failure rolls back all three Gold loads
        # and the corresponding audit record.

        conn.rollback()

        log.exception(
            "Failed loading Gold batch %s. Transaction rolled back.",
            batch_id
        )

        raise

    finally:

        if cur is not None:
            cur.close()

        conn.close()


def copy_upsert_chunk(pdf, spec: dict, conn, cur) -> int:
    """
    Load one Pandas chunk into a PostgreSQL staging table
    and merge it into the Gold target table.

    Connection and transaction are managed by the caller.
    """

    from psycopg2 import sql

    if pdf.empty:
        return 0

    # 1. Select required columns
    cols = spec["cols"]
    pdf = pdf.loc[:, cols]

    # 2. Prepare SQL identifiers
    target_ident = _qualified_identifier(spec["table"])

    pk_cols = spec["pk"]
    additive_cols = spec.get("additive", [])
    average_cols = spec.get("averages", [])

    # 3. Create temporary staging table
    cur.execute(
        "DROP TABLE IF EXISTS _stg_gold"
    )

    cur.execute(
        sql.SQL(
            """
            CREATE TEMP TABLE _stg_gold
            (LIKE {} INCLUDING DEFAULTS)
            ON COMMIT DROP
            """
        ).format(target_ident)
    )

    # 4. Convert Pandas DataFrame into CSV
    buffer = io.StringIO()

    pdf.to_csv(
        buffer,
        header=False,
        index=False,
        na_rep="",
        date_format="%Y-%m-%d %H:%M:%S"
    )

    buffer.seek(0)

    # 5. COPY into staging table
    copy_query = sql.SQL(
        "COPY _stg_gold ({}) FROM STDIN WITH (FORMAT CSV, NULL '')"
    ).format(
        sql.SQL(", ").join(
            sql.Identifier(col) for col in cols
        )
    )

    cur.copy_expert(
        copy_query.as_string(conn),
        buffer
    )

    # 6. Build conflict update expressions
    updates = []

    # Additive metrics: sum existing and incoming values
    for col in additive_cols:

        updates.append(
            sql.SQL(
                "{} = COALESCE(target.{}, 0) + COALESCE(EXCLUDED.{}, 0)"
            ).format(
                sql.Identifier(col),
                sql.Identifier(col),
                sql.Identifier(col)
            )
        )

    # Average metrics: weighted average using trip counts
    for col in average_cols:

        col_ident = sql.Identifier(col)

        updates.append(
            sql.SQL(
                """
                {col} = CASE
                    WHEN target.{col} IS NULL
                        THEN EXCLUDED.{col}

                    WHEN EXCLUDED.{col} IS NULL
                        THEN target.{col}

                    WHEN COALESCE(target.trips, 0) = 0
                        THEN EXCLUDED.{col}

                    WHEN COALESCE(EXCLUDED.trips, 0) = 0
                        THEN target.{col}

                    ELSE (
                        target.{col} * target.trips
                        + EXCLUDED.{col} * EXCLUDED.trips
                    ) / NULLIF(
                        target.trips + EXCLUDED.trips, 0
                    )
                END
                """
            ).format(col=col_ident)
        )

    # Update descriptive columns
    for col in cols:

        if col in pk_cols:
            continue

        if col in additive_cols or col in average_cols:
            continue

        updates.append(
            sql.SQL("{} = EXCLUDED.{}").format(
                sql.Identifier(col),
                sql.Identifier(col)
            )
        )

    # 7. Build INSERT ... ON CONFLICT query
    insert_cols = sql.SQL(", ").join(
        sql.Identifier(col) for col in cols
    )

    conflict_cols = sql.SQL(", ").join(
        sql.Identifier(col) for col in pk_cols
    )

    if updates:
        conflict_action = sql.SQL(
            "DO UPDATE SET {}"
        ).format(
            sql.SQL(", ").join(updates)
        )
    else:
        conflict_action = sql.SQL("DO NOTHING")

    upsert_query = sql.SQL(
        """
        INSERT INTO {} AS target ({})
        SELECT {} FROM _stg_gold
        ON CONFLICT ({})
        {}
        """
    ).format(
        target_ident,
        insert_cols,
        insert_cols,
        conflict_cols,
        conflict_action
    )

    cur.execute(upsert_query)

    # 8. Capture affected rows
    affected_rows = cur.rowcount

    # 9. Remove staging table before next chunk
    cur.execute("DROP TABLE _stg_gold")

    return affected_rows


def build_gold(batch: DataFrame, zones: DataFrame, broadcast_join: bool) -> dict:
    """
    Build the three Gold aggregation DataFrames from a Silver micro-batch.
    """

    
    zone_source = F.broadcast(zones) if broadcast_join else zones

    # Pickup zone lookup
    pu = zone_source.select(
        F.col("location_id").alias("PULocationID"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone").alias("pickup_zone")
    )

    # Drop-off zone lookup
    do = zone_source.select(
        F.col("location_id").alias("DOLocationID"),
        F.col("zone").alias("dropoff_zone")
    )

    
    enriched = (
        batch
        .join(pu, on="PULocationID", how="left")
        .join(do, on="DOLocationID", how="left")
    )

    # --------------------------------------------------
    # 3. GOLD TABLE 1: BOROUGH HOURLY
    # --------------------------------------------------

    borough_hourly = (
        enriched
        .withColumn(
            "window_start",
            F.date_trunc(
                "hour",
                F.col("tpep_pickup_datetime")
            )
        )
        .filter(F.col("pickup_borough").isNotNull())
        .groupBy(
            "pickup_borough",
            "window_start"
        )
        .agg(
            F.count("*").alias("trips"),

            F.round(
                F.sum("total_amount"), 2
            ).alias("total_revenue"),

            F.round(
                F.avg("fare_amount"), 2
            ).alias("avg_fare"),

            F.round(
                F.avg("trip_distance"), 2
            ).alias("avg_distance"),

            F.round(
                F.avg("tip_pct"), 2
            ).alias("avg_tip_pct")
        )
    )

    # --------------------------------------------------
    # 4. GOLD TABLE 2: ZONE FLOWS
    # --------------------------------------------------

    zone_flows = (
        enriched
        .filter(
            F.col("pickup_zone").isNotNull()
            & F.col("dropoff_zone").isNotNull()
        )
        .groupBy(
            "pickup_zone",
            "dropoff_zone"
        )
        .agg(
            F.count("*").alias("trips"),

            F.round(
                F.avg("fare_amount"), 2
            ).alias("avg_fare"),

            F.round(
                F.avg("trip_distance"), 2
            ).alias("avg_distance")
        )
    )

    # --------------------------------------------------
    # 5. GOLD TABLE 3: PAYMENT DAILY
    # --------------------------------------------------

    # Convert Python dictionary into Spark map expression
    payment_map = F.create_map(
        *[
            value
            for key, label in PAYMENT_LABELS.items()
            for value in (F.lit(key), F.lit(label))
        ]
    )

    payment_daily = (
        enriched
        .withColumn(
            "trip_date",
            F.to_date("tpep_pickup_datetime")
        )
        .withColumn(
            "payment_label",
            F.coalesce(
                F.element_at(
                    payment_map,
                    F.col("payment_type").cast("int")
                ),
                F.lit("Unknown")
            )
        )
        .filter(F.col("payment_type").isNotNull())
        .groupBy(
            "trip_date",
            "payment_type",
            "payment_label"
        )
        .agg(
            F.count("*").alias("trips"),

            F.round(
                F.sum("total_amount"), 2
            ).alias("total_revenue")
        )
    )

    return {
        "gold_borough_hourly": borough_hourly,
        "gold_zone_flows": zone_flows,
        "gold_payment_daily": payment_daily
    }




def make_foreachbatch(zones: DataFrame, broadcast_join: bool):

    log = get_logger("silver_to_gold")

    def process(batch: DataFrame, batch_id: int):

        # 1. Skip empty batches
        if batch.isEmpty():
            log.info("Skipping empty batch: %s", batch_id)
            return

        log.info("Processing Silver batch: %s", batch_id)

        # 2. Build Gold aggregations
        gold_dfs = build_gold(
            batch,
            zones,
            broadcast_join
        )

        try:
            # 3. Persist and write each Gold dataset
            for name, gold_df in gold_dfs.items():

                log.info(
                    "Processing %s | Batch %s",
                    name,
                    batch_id
                )

                gold_df.persist(StorageLevel.DISK_ONLY)

                try:
                    # 4. Write batch-specific Parquet output
                    output_path = (
                        config.GOLD_DIR
                        / name
                        / f"batch_id={batch_id}"
                    )

                    (
                        gold_df.write
                        .mode("overwrite")
                        .format("parquet")
                        .save(str(output_path))
                    )

                    log.info(
                        "Gold Parquet written: %s",
                        output_path
                    )

                finally:
                    gold_df.unpersist(blocking=True)

            # 5. Load all three Gold datasets transactionally
            checkpoint_key = str(
                config.CHECKPOINT_DIR / "gold"
            )

            loaded_counts = load_gold_batch(
                gold_dfs=gold_dfs,
                batch_id=batch_id,
                checkpoint_key=checkpoint_key
            )

            log.info(
                "Batch %s PostgreSQL loading completed: %s",
                batch_id,
                loaded_counts
            )

        finally:
            log.info(
                "Finished processing batch: %s",
                batch_id
            )

    return process

def _qualified_identifier(table_name: str):
    """
    Safely construct a PostgreSQL schema-qualified identifier.

    Example:
        taxi_dw.gold_borough_hourly
        becomes:
        "taxi_dw"."gold_borough_hourly"
    """

    from psycopg2 import sql

    parts = table_name.split(".")

    if len(parts) != 2 or not all(parts):
        raise ValueError(
            f"Expected schema-qualified table name, got: {table_name}"
        )

    return sql.Identifier(*parts)


def run(profile: str) -> None:
    """
    Stream the Silver layer through Gold aggregations and load into PostgreSQL.

    TODO:
    - Create a SparkSession with get_spark(profile).
    - Read the zone lookup CSV from config.ZONE_LOOKUP_CSV as a static DataFrame,
      casting LocationID to int and selecting location_id, borough, zone, service_zone.
    - Persist the zones DataFrame (it will be reused in every micro-batch).
    - TRUNCATE all three Gold PostgreSQL tables so the final load exactly reflects
      the current Silver (the upsert makes it idempotent within the run).
    - Infer the Silver Parquet schema from the materialised Silver zone with spark.read.
    - Create a streaming reader over config.SILVER_DIR with the inferred schema and
      maxFilesPerTrigger from the profile.
    - Attach make_foreachbatch(zones, broadcast_join) as the foreachBatch handler,
      set checkpoint to config.CHECKPOINT_DIR / "gold", trigger once=True, and await.
    - Log completion.
    """
    from psycopg2 import sql
    

    spark = None
    zones = None

    try:
        
        log.info("Starting Silver -> Gold pipeline")

        spark = get_spark(profile)

        profile_settings = config.PROFILES[profile]

        broadcast_join = profile_settings.get(
            "broadcast_join",
            True
        )

        log.info("Active Spark profile: %s", profile)
        log.info("Broadcast join enabled: %s", broadcast_join)

        log.info(
            "Loading taxi zone lookup: %s",
            config.ZONE_LOOKUP_CSV
        )

        zones = (
            spark.read
            .format("csv")
            .option("header", True)
            .option("inferSchema", True)
            .load(str(config.ZONE_LOOKUP_CSV))
            .withColumn(
                "location_id",
                F.col("LocationID").cast("int")
            )
            .select(
                "location_id",
                F.col("Borough").alias("borough"),
                F.col("Zone").alias("zone"),
                F.col("service_zone")
            )
        )

        zones.persist(StorageLevel.DISK_ONLY)

        log.info("Taxi zone lookup loaded and persisted")
        log.info("Truncating existing Gold tables")

        conn = pg_connect()
        cur = None

        try:
            cur = conn.cursor()

            for name, spec in GOLD_TABLES.items():

                table_name = spec["table"]

                cur.execute(
                    sql.SQL("TRUNCATE TABLE {}").format(
                        _qualified_identifier(table_name)
                    )
                )

                log.info(
                    "Truncated Gold table: %s",
                    table_name
                )

            # Commit all three truncations together
            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            if cur is not None:
                cur.close()

            conn.close()

        silver_path = str(config.SILVER_DIR)

        log.info(
            "Inferring Silver schema from: %s",
            silver_path
        )

        silver_schema = (
            spark.read
            .format("parquet")
            .load(silver_path)
            .schema
        )

        log.info("Silver schema inferred successfully")

        silver_stream = (
            spark.readStream
            .format("parquet")
            .schema(silver_schema)
            .option(
                "maxFilesPerTrigger",
                profile_settings["max_files_per_trigger"]
            )
            .load(silver_path)
        )

        log.info("Silver streaming reader configured")

        checkpoint_dir = config.CHECKPOINT_DIR / "gold"

        checkpoint_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        log.info(
            "Checkpoint directory: %s",
            checkpoint_dir
        )
        process_batch = make_foreachbatch(
            zones,
            broadcast_join
        )

        query = (
            silver_stream.writeStream
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                str(checkpoint_dir)
            )
            .queryName("silver_to_gold")
            .trigger(availableNow=True)
            .start()
        )

        log.info("Silver -> Gold streaming query started")

        # --------------------------------------------------
        # 9. WAIT FOR STREAMING COMPLETION
        # --------------------------------------------------

        query.awaitTermination()

        log.info(
            "Silver -> Gold pipeline completed successfully"
        )

    except Exception:
        log.exception(
            "Silver -> Gold pipeline execution failed"
        )
        raise

    finally:
        # --------------------------------------------------
        # 10. RELEASE RESOURCES
        # --------------------------------------------------

        if zones is not None:
            zones.unpersist(blocking=True)
            log.info("Zone lookup cache released")

        if spark is not None:
            log.info("Stopping SparkSession")
            spark.stop()
            log.info("SparkSession stopped")


    

    

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default=config.ACTIVE_PROFILE, choices=["v1", "v2"])
    a = ap.parse_args()
    run(a.profile)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
