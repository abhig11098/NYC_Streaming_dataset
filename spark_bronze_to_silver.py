"""
spark_bronze_to_silver.py — PySpark Structured Streaming: Bronze → Silver.

Reads the raw Bronze JSON landing zone as a file stream and applies, in order:
  1. Schema enforcement   — from_json() against a predefined StructType
  2. Corrupt handling      — malformed rows routed to a quarantine stream via _corrupt_record
  3. Rule-based validation — range / sanity checks → invalid rows quarantined with a reason
  4. Missing-value policy   — fillna() for approved nullable fields, dropna() for identifiers
  5. Deduplication         — withWatermark(event_time, 10 min).dropDuplicates([business_key])
  6. Partitioned write      — Silver as Parquet partitioned by year, month of event_time

Two streaming queries (silver + quarantine) run off the same Bronze source so that
nothing is silently dropped: every Bronze record ends up in exactly one of the two.

Run:  python spark_bronze_to_silver.py --profile v2 [--once]
"""
from __future__ import annotations

import argparse

from pyspark.sql import functions as F

import config
from streaming_utils import get_logger, get_spark, build_trip_struct

log = get_logger("bronze->silver")


def parse_bronze(spark, profile: str):
    """
    Read the Bronze text files as a streaming DataFrame and parse each JSON line
    into typed columns using the canonical TRIP_SCHEMA.

    TODO:
    - Use spark.readStream with format="text", recursiveFileLookup=True, and
      maxFilesPerTrigger from config.PROFILES[profile].
    - Load from config.BRONZE_DIR.
    - Call build_trip_struct() to get the schema.
    - Apply F.from_json() on the "value" column in PERMISSIVE mode, setting
      columnNameOfCorruptRecord to "_corrupt_record".
    - Expand all struct fields with select("d.*") and keep the raw "value" column
      aliased as "raw_json".
    - Return the parsed DataFrame.
    """
    from pyspark.sql import functions as F
    raw_df = (
        spark.readStream
        .format("text")
        .option("recursiveFileLookup", "true")
        .option(
            "maxFilesPerTrigger",
            config.PROFILES[profile]["max_files_per_trigger"]
        )
        .load(str(config.BRONZE_DIR))
    )

    schema = build_trip_struct()

    parsed_df = raw_df.select(
        F.from_json(
            F.col("value"),
            schema,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        ).alias("d"),
        F.col("value").alias("raw_json")
    )

    parsed_df = parsed_df.select(
        "d.*",
        "raw_json"
    )

    return parsed_df


def with_validation(df):
    """
    Add is_corrupt (boolean) and reject_reason (string) columns based on business rules.

    TODO:
    - Mark is_corrupt=True when _corrupt_record is not null OR the event-time column is null.
    - Build reject_reason using chained F.when() expressions (first matching rule wins):
        * "null_business_identifier" — trip_key or trip_id is null
        * "null_location"            — PULocationID or DOLocationID is null
        * "negative_amount"          — fare_amount or total_amount is below the configured minimum
        * "distance_out_of_range"    — trip_distance is outside [min, max]
        * "passenger_out_of_range"   — passenger_count exceeds the configured maximum
        * "location_id_out_of_range" — PULocationID or DOLocationID is outside [1, 265]
        * "dropoff_before_pickup"    — tpep_dropoff_datetime < tpep_pickup_datetime
        * "trip_too_long"            — trip duration exceeds config max_trip_hours in seconds
    - Use config.VALIDATION_RULES for all thresholds; default to None for valid records.
    - Return the DataFrame with is_corrupt and reject_reason columns appended.
    """
    rules = config.VALIDATION_RULES

    is_corrupt = (
        F.col("_corrupt_record").isNotNull()
        | F.col("tpep_pickup_datetime").isNull()
    )

    reject_reason = (
    F.when(
        F.col("_corrupt_record").isNotNull(),
        "unparseable_json"
    )
    .when(
        F.col("tpep_pickup_datetime").isNull(),
        "null_event_time"
    )
    .when(
        F.col("trip_key").isNull() | F.col("trip_id").isNull(),
        "null_business_identifier"
    )
    .when(
        F.col("PULocationID").isNull() | F.col("DOLocationID").isNull(),
        "null_location"
    )
    .when(
        (F.col("fare_amount") < rules["fare_amount_min"])
        | (F.col("total_amount") < rules["total_amount_min"]),
        "negative_amount"
    )
    .when(
        (F.col("trip_distance") < rules["trip_distance_min"])
        | (F.col("trip_distance") > rules["trip_distance_max"]),
        "distance_out_of_range"
    )
    .when(
        (F.col("passenger_count") < rules["passenger_count_min"])
        | (F.col("passenger_count") > rules["passenger_count_max"]),
        "passenger_out_of_range"
    )
    .when(
        (F.col("PULocationID") < rules["min_location_id"])
        | (F.col("PULocationID") > rules["max_location_id"])
        | (F.col("DOLocationID") < rules["min_location_id"])
        | (F.col("DOLocationID") > rules["max_location_id"]),
        "location_id_out_of_range"
    )
    .when(
        F.col("tpep_dropoff_datetime").isNull(),
        "null_dropoff_time"
    )
    .when(
        F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"),
        "dropoff_before_pickup"
    )
    .when(
        (
            F.col("tpep_dropoff_datetime").cast("long")
            - F.col("tpep_pickup_datetime").cast("long")
        ) > (rules["max_trip_hours"] * 3600),
        "trip_too_long"
    )
    .otherwise(F.lit(None).cast("string"))
)
    return (
        df
        .withColumn("is_corrupt", is_corrupt)
        .withColumn("reject_reason", reject_reason)
    )

def clean_valid(df):
    """
    Apply null-filling, derive tip_pct, add event-time partition columns, and
    select the final Silver column set.

    TODO:
    - For each column in config.NULLABLE_FILL, use F.coalesce() to fill nulls
      with the configured default value.
    - Derive tip_pct = tip_amount / fare_amount when fare_amount > 0, else 0.0.
    - Add "year" and "month" columns from config.EVENT_TIME_COLUMN using F.year()
      and F.month().
    - Select only the columns from config.TRIP_SCHEMA (excluding "_corrupt_record")
      plus tip_pct, year, and month.
    - Return the cleaned DataFrame.
    """
    from pyspark.sql import functions as F

    # Filling approved  nullable fields as per config.NULLABLE_FILL
    for column, default_value in config.NULLABLE_FILL.items():
          df = df.withColumn(
              column,
              F.coalesce(F.col(column), F.lit(default_value))
          )

    #Calculating tip_percentage
    df = df.withColumn(
        "tip_pct",
        F.when(
            F.col("fare_amount") > 0,
            F.col("tip_amount") / F.col("fare_amount")
        ).otherwise(F.lit(0.0))
    )

    event_time = config.EVENT_TIME_COLUMN

    df = (
        df
        .withColumn("year", F.year(F.col(event_time)))
        .withColumn("month", F.month(F.col(event_time)))
    )

    silver_columns = [
        name
        for name, data_type, nullable in config.TRIP_SCHEMA
    ]

    silver_columns.extend(["tip_pct", "year", "month"])

    return df.select(*silver_columns)
    



def run(profile: str, once: bool) -> None:
    """
    Start the Bronze → Silver and Bronze → Quarantine streaming queries.

    TODO:
    - Obtain a SparkSession via get_spark(profile).
    - Build the parsed and validated DataFrame: parse_bronze → with_validation.
    - Split into two DataFrames:
        * valid:    rows where is_corrupt is False AND reject_reason is null.
        * rejected: rows where is_corrupt is True OR reject_reason is not null.
    - Apply clean_valid() to the valid stream; then apply watermark and dropDuplicates
      on [config.BUSINESS_KEY, config.EVENT_TIME_COLUMN].
    - Write the Silver stream to config.SILVER_DIR as partitioned Parquet (year, month),
      using config.CHECKPOINT_DIR / "silver" as the checkpoint location.
    - Build the quarantine stream by selecting raw_json, a coalesced reject_reason
      (falling back to "unparseable_json" for corrupt records or "schema_violation"),
      and a current_timestamp() as quarantined_at.
    - Write the quarantine stream to config.QUARANTINE_DIR as JSON,
      using config.CHECKPOINT_DIR / "quarantine" as the checkpoint location.
    - Use trigger(once=True) if once=True, else trigger(processingTime=...) from profile.
    - If once=True: await both queries, capture progress metrics, log completion.
      Otherwise: call spark.streams.awaitAnyTermination().
    """
    from pyspark.sql import functions as F

    #Initialize spark and logger
    spark = get_spark(profile)
    log = get_logger(__name__)

    profile_settings = config.PROFILES[profile]

    parsed_df = parse_bronze(spark, profile)
    validated_df = with_validation(parsed_df)

    # 3. Split records into valid and rejected streams
    valid_df = validated_df.filter(
        (F.col("is_corrupt") == False)
        & F.col("reject_reason").isNull()
    )

    rejected_df = validated_df.filter(
        (F.col("is_corrupt") == True)
        | F.col("reject_reason").isNotNull()
    )

    silver_df = clean_valid(valid_df)

    #Applying event time watermark
    silver_df = (
        silver_df
        .withWatermark(
            config.EVENT_TIME_COLUMN,
            config.WATERMARK_DELAY
        )
        .dropDuplicates([
            config.BUSINESS_KEY
            
        ])
    )

    quarantine_df = rejected_df.select(
        F.col("raw_json"),
        F.coalesce(
            F.col("reject_reason"),
            F.when(
                F.col("is_corrupt"),
                F.lit("unparseable_json")
            ).otherwise(F.lit("schema_violation"))
        ).alias("reject_reason"),
        F.current_timestamp().alias("quarantined_at")
    )
    silver_checkpoint = config.CHECKPOINT_DIR / "silver"
    quarantine_checkpoint = config.CHECKPOINT_DIR / "quarantine"

    silver_checkpoint.mkdir(parents=True, exist_ok=True)
    quarantine_checkpoint.mkdir(parents=True, exist_ok=True)

    silver_writer = (
        silver_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", str(config.SILVER_DIR))
        .option("checkpointLocation", str(silver_checkpoint))
        .partitionBy("year", "month")
        .queryName("bronze_to_silver")
    )

    quarantine_writer = (
        quarantine_df.writeStream
        .format("json")
        .outputMode("append")
        .option("path", str(config.QUARANTINE_DIR))
        .option("checkpointLocation", str(quarantine_checkpoint))
        .queryName("bronze_to_quarantine")
    )

    if once:
        silver_writer = silver_writer.trigger(once=True)
        quarantine_writer = quarantine_writer.trigger(once=True)
    else:
        trigger_interval = profile_settings["trigger_interval"]

        silver_writer = silver_writer.trigger(
            processingTime=trigger_interval
        )
        quarantine_writer = quarantine_writer.trigger(
            processingTime=trigger_interval
        )

    # 11. Start both streaming queries
    silver_query = silver_writer.start()
    quarantine_query = quarantine_writer.start()

    log.info("Silver and Quarantine streaming queries started")

    # 12. Handle execution based on once flag
    if once:
        silver_query.awaitTermination()
        quarantine_query.awaitTermination()

        # Capture latest progress metrics
        silver_progress = silver_query.lastProgress
        quarantine_progress = quarantine_query.lastProgress

        log.info("Silver query progress: %s", silver_progress)
        log.info("Quarantine query progress: %s", quarantine_progress)

        log.info("Bronze → Silver → Quarantine processing completed")

    else:
        spark.streams.awaitAnyTermination()




def _capture_progress(query, profile: str) -> None:
    """Summarise micro-batch metrics from the streaming query for benchmarking."""
    import json
    prog = [p for p in query.recentProgress if p.get("numInputRows", 0) > 0]
    if not prog:
        return
    durations = [p["durationMs"].get("triggerExecution", 0) for p in prog]
    rows = sum(p["numInputRows"] for p in prog)
    total_ms = sum(durations)
    stats = {
        "profile": profile,
        "batches": len(prog),
        "input_rows": int(rows),
        "total_batch_ms": int(total_ms),
        "avg_batch_latency_ms": round(total_ms / len(prog), 1),
        "processed_rows_per_sec": round(rows / (total_ms / 1000), 1) if total_ms else 0,
    }
    (config.CHECKPOINT_DIR / f"silver_stats_{profile}.json").write_text(
        json.dumps(stats, indent=2))
    log.info(f"micro-batch: {stats['batches']} batch(es), "
             f"avg {stats['avg_batch_latency_ms']}ms, "
             f"{stats['processed_rows_per_sec']:,.0f} rows/s")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default=config.ACTIVE_PROFILE, choices=["v1", "v2"])
    ap.add_argument("--once", action="store_true",
                    help="process all currently-available Bronze files then stop")
    a = ap.parse_args()
    run(a.profile, a.once)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
