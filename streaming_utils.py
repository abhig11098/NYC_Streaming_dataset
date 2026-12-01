"""
streaming_utils.py — shared helpers for the NYC Taxi streaming pipeline.

Kept deliberately dependency-light: the Spark and Kafka imports are done lazily
inside the functions that need them so that, for example, the Kafka producer does
not have to import PySpark just to publish messages.
"""
from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
import os
import config


# --------------------------------------------------------------------------- #
# Logging — one consistent format, to console and to logs/pipeline.log
# --------------------------------------------------------------------------- #
def get_logger(name: str) -> logging.Logger:
    """
    Create and return a named logger that writes to both the console and
    logs/pipeline.log using a consistent timestamp format.

    TODO:
    - Return the existing logger if it already has handlers (avoid duplicating handlers).
    - Set the log level to INFO.
    - Attach a StreamHandler (console) and a FileHandler (config.LOG_DIR / "pipeline.log").
    - Use a consistent format: timestamp | name | level | message.
    """
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)

    #Ensuring logs directory exists
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(
        "%(asctime)s | %(name)s | %(levelname)s | %(message)s"
    )

    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    log_file = config.LOG_DIR / "pipeline.log"
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    # Attaching handlers to logger
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger


# --------------------------------------------------------------------------- #
# Business key — deterministic md5 over the natural columns of a trip.
# Two messages describing the *same* real-world trip hash identically, which is
# what lets dropDuplicates() collapse at-least-once Kafka redeliveries.
# --------------------------------------------------------------------------- #
def trip_business_key(vendor_id, pickup, pu_loc, do_loc, total, fare) -> str:
    """
    Compute a deterministic MD5 hash over the trip's natural key columns.

    TODO:
    - Concatenate vendor_id, pickup, pu_loc, do_loc, total, and fare into a
      single pipe-delimited string.
    - Return the MD5 hex digest of that string encoded as UTF-8.
    """
    

    business_key = f"{vendor_id}|{pickup}|{pu_loc}|{do_loc}|{total}|{fare}"

   
    encoded_key = business_key.encode("utf-8")

    
    return hashlib.md5(encoded_key).hexdigest()

# --------------------------------------------------------------------------- #
# Spark StructType built from the declarative schema in config.TRIP_SCHEMA
# --------------------------------------------------------------------------- #
_SPARK_TYPES = {
    "long": "LongType", "integer": "IntegerType", "double": "DoubleType",
    "string": "StringType", "timestamp": "TimestampType",
}


def build_trip_struct():
    """
    Build and return a PySpark StructType from config.TRIP_SCHEMA.

    TODO:
    - Import the required PySpark type classes lazily inside this function.
    - Iterate over config.TRIP_SCHEMA (name, type_str, nullable) and build a
      StructField for each column.
    - Append a nullable StringType field named "_corrupt_record" so Spark can
      capture rows that fail schema parsing (PERMISSIVE mode).
    - Return the completed StructType.
    """
    from pyspark.sql.types import (
        StructType,
        StructField,
        LongType,
        IntegerType,
        DoubleType,
        StringType,
        TimestampType
    )

    spark_types = {
        "long": LongType,
        "integer": IntegerType,
        "double": DoubleType,
        "string": StringType,
        "timestamp": TimestampType,
    }

    fields = []

    for name, type_str, nullable in config.TRIP_SCHEMA:

        type_key = type_str.lower()

        if type_key not in  spark_types:
            raise ValueError(f"Unsupported Spark data type: {type_str}")
        
        spark_type = spark_types[type_str.lower()]

        
        fields.append(
            StructField(name, spark_type(), nullable)
        )

    fields.append(
        StructField("_corrupt_record", StringType(), True)
    )

    
    return StructType(fields)

def get_spark(profile: str):
    """
    Create and return a local SparkSession configured for the given profile.

    TODO:
    - Import SparkSession lazily inside this function.
    - Build the session with the app name from config and master="local[*]".
    - Apply all key-value pairs from config.spark_conf(profile).
    - Set the Spark log level to WARN and return the session.
    """
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName(config.SPARK_APP_NAME)
        .master("local[*]")
    )

    for key, value in config.spark_conf(profile).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark





# --------------------------------------------------------------------------- #
# Kafka admin — create the topic if it does not exist
# --------------------------------------------------------------------------- #
def ensure_topic(log: logging.Logger | None = None) -> None:
    """
    Create the Kafka trips topic if it does not already exist.

    TODO:
    - Import KafkaAdminClient, NewTopic, and TopicAlreadyExistsError lazily.
    - Create a KafkaAdminClient connected to config.KAFKA_BOOTSTRAP.
    - Attempt to create a NewTopic using config.TOPIC_TRIPS, config.NUM_PARTITIONS,
      and config.REPLICATION_FACTOR.
    - Catch TopicAlreadyExistsError and log appropriately.
    - Always close the admin client in a finally block.
    """
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError
    admin = None
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=config.KAFKA_BOOTSTRAP
        )

        
        topic = NewTopic(
            name=config.TOPIC_TRIPS,
            num_partitions=config.NUM_PARTITIONS,
            replication_factor=config.REPLICATION_FACTOR
        )

        
        admin.create_topics([topic])

        if log:
            log.info(f"Kafka topic '{config.TOPIC_TRIPS}' created successfully.")

    except TopicAlreadyExistsError:
        if log:
            log.info(f"Kafka topic '{config.TOPIC_TRIPS}' already exists.")
    finally:
        #closing admin client
        if admin is not None:
            admin.close()

# --------------------------------------------------------------------------- #
# Producer-side checkpoint (last extracted PK) — JSON file, idempotent restart
# --------------------------------------------------------------------------- #
def read_producer_offset() -> int:

    if not config.PRODUCER_CHECKPOINT.exists():
        return 0

    try:
        with open(config.PRODUCER_CHECKPOINT, "r") as file:
            checkpoint = json.load(file)

        last_id = int(checkpoint.get("last_trip_id", 0))

        if last_id < 0:
            raise ValueError("Invalid negative producer offset")

        return last_id

    except (json.JSONDecodeError, ValueError, TypeError) as exc:
        raise RuntimeError(
            f"Invalid producer checkpoint: {exc}"
        ) from exc

    
def write_producer_offset(last_id: int) -> None:

    config.PRODUCER_CHECKPOINT.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_file = config.PRODUCER_CHECKPOINT.with_suffix(".tmp")

    with open(temp_file, "w", encoding="utf-8") as file:
        json.dump(
            {"last_trip_id": last_id},
            file,
            indent=4
        )
        file.flush()
        
        os.fsync(file.fileno())

    temp_file.replace(config.PRODUCER_CHECKPOINT)

# --------------------------------------------------------------------------- #
# Postgres connection helper
# --------------------------------------------------------------------------- #
def pg_connect(dbname: str | None = None):
    """
    Return an open psycopg2 connection using parameters from config.PG.

    TODO:
    - Import psycopg2 lazily inside this function.
    - Copy config.PG into a local params dict.
    - If dbname is provided, override the "dbname" key.
    - If the password is empty, remove it from params (supports local peer/trust auth).
    - Return psycopg2.connect(**params).
    """
    import psycopg2
    params = config.PG.copy()

    if dbname is not None:
        params["dbname"] = dbname

    #Step 3
    if not params.get("password"):
        params.pop("password", None)

    return psycopg2.connect(**params)


def df_to_md(df) -> str:
    """Tiny pandas-DataFrame → GitHub-markdown-table renderer (no tabulate needed)."""
    cols = list(df.columns)
    head = "| " + " | ".join(str(c) for c in cols) + " |"
    sep = "| " + " | ".join("---" for _ in cols) + " |"
    rows = ["| " + " | ".join(str(v) for v in r) + " |"
            for r in df.itertuples(index=False, name=None)]
    return "\n".join([head, sep, *rows])
