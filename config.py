"""
config.py — single source of truth for the NYC Taxi real-time streaming pipeline.

Everything that another module needs to know — paths, Postgres connection, Kafka
settings, the canonical event schema, business keys, validation rules and the two
performance profiles (V1 baseline vs V2 optimised) — lives here so the rest of the
codebase stays declarative and there are no magic numbers scattered around.
"""
from __future__ import annotations

import os
from pathlib import Path

# --------------------------------------------------------------------------- #
# Paths (all relative to this file so the folder is fully portable)
# --------------------------------------------------------------------------- #
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"                       # raw source files live here
LAKE_DIR = BASE_DIR / "lake"                       # bronze / silver / gold zones
BRONZE_DIR = LAKE_DIR / "bronze_data"              # raw immutable ingest from Kafka
SILVER_DIR = LAKE_DIR / "silver"                   # validated, deduplicated, cleaned
GOLD_DIR = LAKE_DIR / "gold"                       # business-ready curated outputs
QUARANTINE_DIR = LAKE_DIR / "quarantine"           # malformed / rejected records
CHECKPOINT_DIR = LAKE_DIR / "checkpoints"          # Spark Structured Streaming state
LOG_DIR = BASE_DIR / "logs"
REPORT_DIR = BASE_DIR                              # markdown/csv reports written here

for _d in (DATA_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, QUARANTINE_DIR,
           CHECKPOINT_DIR, LOG_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# Source data files (real NYC TLC open data)
RAW_PARQUET = DATA_DIR / "yellow_tripdata_2024-01.parquet"
ZONE_LOOKUP_CSV = DATA_DIR / "taxi_zone_lookup.csv"

# --------------------------------------------------------------------------- #
# PostgreSQL  (source *and* target live in the same instance, different schemas)
# --------------------------------------------------------------------------- #
PG = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": int(os.getenv("PGPORT", "5432")),
    "dbname": os.getenv("PGDATABASE", "taxi_stream"),
    "user": os.getenv("PGUSER", os.getenv("USER", "postgres")),
    "password": os.getenv("PGPASSWORD", "admin"),
}
SRC_SCHEMA = "taxi_src"        # operational source system (where the stream originates)
DW_SCHEMA = "taxi_dw"          # analytics warehouse (where gold lands)
SRC_TABLE = f"{SRC_SCHEMA}.trips"
ZONE_TABLE = f"{SRC_SCHEMA}.zones"

# How much of the month to load into the source DB. ~1.2M rows ≈ ~200 MB
# in Postgres, matching the brief's development and testing envelope.
SOURCE_ROW_LIMIT = int(os.getenv("SOURCE_ROW_LIMIT", "1200000"))

# --------------------------------------------------------------------------- #
# Kafka
# --------------------------------------------------------------------------- #
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_TRIPS = "taxi.trips.raw"
CONSUMER_GROUP = "bronze-writer"
NUM_PARTITIONS = 3
REPLICATION_FACTOR = 1

# Incremental extraction cursor: we use the monotonically-increasing surrogate PK.
# (last_updated timestamp column is also maintained for the timestamp-cursor variant.)
EXTRACT_CURSOR_COLUMN = "trip_id"            # monotonic BIGSERIAL primary key
EXTRACT_TIMESTAMP_COLUMN = "last_updated"    # alternative timestamp cursor
PRODUCER_CHECKPOINT = CHECKPOINT_DIR / "producer_offset.json"

# Simulate at-least-once delivery: re-emit this fraction of records as duplicates so
# the downstream watermarked dropDuplicates() has something real to remove.
DUPLICATE_FRACTION = float(os.getenv("DUPLICATE_FRACTION", "0.01"))
# Inject this fraction of deliberately malformed messages to exercise the quarantine.
CORRUPT_FRACTION = float(os.getenv("CORRUPT_FRACTION", "0.005"))
RANDOM_SEED = 42

# --------------------------------------------------------------------------- #
# Event schema  (the contract Spark enforces with from_json / StructType)
# --------------------------------------------------------------------------- #
EVENT_TIME_COLUMN = "tpep_pickup_datetime"   # business event-time for watermark + partitions
BUSINESS_KEY = "trip_key"                    # deterministic md5 hash — dedup key
WATERMARK_DELAY = "10 minutes"

# (name, spark_type, nullable)  — mandatory identifiers are NOT nullable
TRIP_SCHEMA = [
    ("trip_id", "long", False),
    ("trip_key", "string", False),
    ("VendorID", "integer", True),
    ("tpep_pickup_datetime", "timestamp", False),
    ("tpep_dropoff_datetime", "timestamp", True),
    ("passenger_count", "integer", True),
    ("trip_distance", "double", True),
    ("RatecodeID", "integer", True),
    ("store_and_fwd_flag", "string", True),
    ("PULocationID", "integer", True),
    ("DOLocationID", "integer", True),
    ("payment_type", "integer", True),
    ("fare_amount", "double", True),
    ("extra", "double", True),
    ("mta_tax", "double", True),
    ("tip_amount", "double", True),
    ("tolls_amount", "double", True),
    ("improvement_surcharge", "double", True),
    ("total_amount", "double", True),
    ("congestion_surcharge", "double", True),
    ("airport_fee", "double", True),
    ("last_updated", "timestamp", True),
]

# Columns that may NOT be null after cleaning -> dropna() targets (business identifiers)
MANDATORY_FIELDS = ["trip_id", "trip_key", "tpep_pickup_datetime",
                    "PULocationID", "DOLocationID"]
# Columns where a null is acceptable and gets a default -> fillna() targets
NULLABLE_FILL = {
    "passenger_count": 1,
    "congestion_surcharge": 0.0,
    "airport_fee": 0.0,
    "RatecodeID": 99,            # 99 = "unknown" per TLC data dictionary
    "store_and_fwd_flag": "N",
}

# Rule-based validation thresholds (anything outside -> rejected to quarantine)
VALIDATION_RULES = {
    "fare_amount_min": 0.0,
    "total_amount_min": 0.0,
    "trip_distance_min": 0.0,
    "trip_distance_max": 200.0,         # miles — guards GPS glitches
    "passenger_count_min": 0,
    "passenger_count_max": 8,
    "max_trip_hours": 12,               # pickup→dropoff sanity bound
    "min_location_id": 1,
    "max_location_id": 265,
}

# --------------------------------------------------------------------------- #
# Spark / performance profiles
# --------------------------------------------------------------------------- #
SPARK_APP_NAME = "nyc-taxi-streaming"

# Two profiles benchmarked head-to-head by benchmark.py.
#   v1 = naive baseline   |   v2 = tuned (broadcast join, bigger batches, compaction)
#
# TODO (Task 4.1 / 4.3):
# - Fill in the v1 baseline settings using Spark defaults (e.g. shuffle_partitions=200,
#   max_files_per_trigger=1, no compression, no broadcast join).
# - Fill in the v2 optimised settings: right-size shuffle partitions for a local box,
#   increase max_files_per_trigger for larger micro-batches, enable broadcast_zone_join,
#   and set a state_ttl to bound Spark streaming state.
# - Refer to the Capstone Workflow (Stage 4) for which levers to tune.
PROFILES = {
    "v1": {
        # TODO: set trigger_interval, max_files_per_trigger, shuffle_partitions,
        #       broadcast_zone_join, state_ttl for the V1 baseline
        "trigger_interval": "10 seconds",
        "max_files_per_trigger": 1,
        "shuffle_partitions": 200,
        "broadcast_zone_join": False,
        "state_ttl": None,
    },
    "v2": {
        # TODO: set each key with the optimised V2 values
        "trigger_interval": "10 seconds",
        "max_files_per_trigger": 10,
        "shuffle_partitions": 8,
        "broadcast_zone_join": True,
        "state_ttl": "10 minutes",
    },
}

# Kafka producer tuning (Stage 4 performance section): v2 batches + compresses.
#
# TODO (Task 4.3):
# - Fill in the v1 baseline Kafka producer settings (small batch, no linger, no compression).
# - Fill in the v2 optimised settings: larger batch_size, a non-zero linger_ms,
#   and a compression_type (e.g. "gzip").
PRODUCER_PROFILES = {
    "v1": {
        # TODO: set batch_size, linger_ms, compression_type for V1 baseline
        "batch_size": 16384,         
        "linger_ms": 0,              
        "compression_type": None, 
    },
    "v2": {
        # TODO: set batch_size, linger_ms, compression_type for V2 optimised
        "batch_size": 65536,          # 64 KB
        "linger_ms": 10,              # Wait up to 10 ms for more messages
        "compression_type": "gzip",   # Compress message batches
    },
}

ACTIVE_PROFILE = os.getenv("PIPELINE_PROFILE", "v2")


def spark_conf(profile: str) -> dict:
    """
    Return the SparkSession config dict for the given performance profile.

    TODO:
    - Read the shuffle_partitions value from PROFILES[profile].
    - Return a dict of Spark config key-value pairs (all values must be strings).
    - Include: spark.sql.shuffle.partitions, spark.sql.session.timeZone (UTC),
      spark.sql.streaming.schemaInference (false), spark.driver.memory,
      and spark.sql.streaming.minBatchesToRetain.
    """
    settings = PROFILES[profile]

    #Reading shuffle partitions value from PROFILES[profile]
    
    shuffle_partitions = settings["shuffle_partitions"]

    return {
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.streaming.schemaInference": "false",
        "spark.driver.memory": "2g",
        "spark.sql.streaming.minBatchesToRetain": "2",
    }
