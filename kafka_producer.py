"""
kafka_producer.py — incremental extraction from PostgreSQL → Kafka.

Reads taxi_src.trips in monotonic primary-key order (WHERE trip_id > last_offset),
serialises each row to JSON and publishes to the Kafka topic. The monotonic-key cursor
makes extraction deterministic, restartable and offset-free (LIMIT/OFFSET is avoided).

Two realities of a real streaming backbone are simulated on purpose so the downstream
Spark job has something to actually handle:
  * at-least-once delivery  → a small fraction of records are re-emitted (duplicates)
  * upstream corruption     → a small fraction of messages are malformed JSON / nulls

Run:  python kafka_producer.py --profile v2 [--limit N]
"""
from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime

import config
from streaming_utils import (get_logger, pg_connect, ensure_topic,
                             read_producer_offset, write_producer_offset)

log = get_logger("producer")

SELECT_COLS = [
    "trip_id", "trip_key", "vendor_id", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "ratecode_id", "store_and_fwd_flag",
    "pu_location_id", "do_location_id", "payment_type", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
    "congestion_surcharge", "airport_fee", "last_updated",
]
# JSON keys mirror the canonical TRIP_SCHEMA (camelCase TLC names where applicable).
JSON_KEYS = [
    "trip_id", "trip_key", "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
    "congestion_surcharge", "airport_fee", "last_updated",
]


def make_producer(profile: str):
    """
    Create and return a KafkaProducer configured for the given performance profile.

    TODO:
    - Import KafkaProducer lazily inside this function.
    - Look up the profile settings from config.PRODUCER_PROFILES[profile].
    - Configure the producer with: bootstrap_servers, UTF-8 value/key serialisers,
      batch_size, linger_ms, acks="all", and retries=3.
    - Add compression_type only when the profile setting is not None.
    - Return the configured KafkaProducer.
    """
    from kafka import KafkaProducer
    settings = config.PRODUCER_PROFILES[profile]

    producer_config = {
        "bootstrap_servers": config.KAFKA_BOOTSTRAP,
        "value_serializer": lambda value: value.encode("utf-8"),
        "key_serializer": lambda key: (
            key.encode("utf-8") if key is not None else None
        ),
        "batch_size": settings["batch_size"],
        "linger_ms": settings["linger_ms"],
        "acks": "all",
        "retries": 3,
    }
    if settings.get("compression_type") is not None:
        producer_config["compression_type"] = settings["compression_type"]

    return KafkaProducer(**producer_config)



    
def row_to_json(row: dict) -> str:
    """
    Serialise a database row dict to a JSON string using the canonical JSON_KEYS.

    TODO:
    - Iterate over JSON_KEYS and SELECT_COLS in parallel (zip).
    - Convert datetime values to ISO-format strings (sep=" ").
    - Return json.dumps() of the resulting dict, using default=str for any
      remaining non-serialisable types.
    """
    result = {}

    for json_key, db_column in zip(JSON_KEYS, SELECT_COLS):

        value = row.get(db_column)

        if isinstance(value, datetime):
            value = value.isoformat(sep=" ")

        result[json_key] = value

    return json.dumps(result, default=str)

def corrupt(payload: str, rng: random.Random) -> str:
    """
    Return a deliberately malformed variant of the payload to exercise the quarantine path.

    TODO:
    - Randomly choose one of three corruption modes: "truncate", "null_key", "bad_type".
    - "truncate": return the first half of the payload string (invalid JSON).
    - "null_key": parse the JSON, set PULocationID to None, re-serialise.
    - "bad_type": parse the JSON, set fare_amount to a non-numeric string, re-serialise.
    """
    mode = rng.choice(["truncate", "null_key", "bad_type"])

    if mode == "truncate":
        return payload[:len(payload) // 2]

    data = json.loads(payload)

    if mode == "null_key":
        data["PULocationID"] = None

    elif mode == "bad_type":
        data["fare_amount"] = "INVALID_AMOUNT"

    return json.dumps(data)
    

def run(profile: str, limit: int | None, reset: bool) -> dict:
    """
    Extract trips incrementally from PostgreSQL and publish them to Kafka.

    TODO:
    - Call ensure_topic(log) to create the topic if needed.
    - Initialise a seeded random.Random with config.RANDOM_SEED.
    - If reset is True, write offset 0 using write_producer_offset.
    - Read the current offset with read_producer_offset().
    - Open a server-side PostgreSQL cursor (name="extract_cursor") with itersize=10000.
    - Query SELECT_COLS from config.SRC_TABLE WHERE trip_id > offset, ordered by trip_id.
      If limit is provided, add AND trip_id <= offset + limit.
    - For each row:
        * Serialise to JSON with row_to_json().
        * Publish to config.TOPIC_TRIPS with key=trip_key.
        * With probability config.DUPLICATE_FRACTION, re-publish the same payload.
        * With probability config.CORRUPT_FRACTION, publish a corrupted variant.
        * Track the last trip_id seen.
        * Log progress every 100,000 records.
    - Flush and close the producer; close the cursor and connection.
    - Persist the last trip_id with write_producer_offset().
    - Log final counts and return a stats dict with keys: unique, duplicates, corrupt,
      total, seconds, throughput_rps, last_trip_id.
    """
    ensure_topic(log)
    rng = random.Random(config.RANDOM_SEED)

    if reset:
        write_producer_offset(0)
        log.info("Producer checkpoint reset to 0.")

    offset = read_producer_offset()
    last_trip_id = offset

    log.info(f"Starting extraction from trip_id > {offset}")

    unique_count = 0
    duplicate_count = 0
    corrupt_count = 0

    start_time = time.time()

    producer = None
    conn = None
    cur = None

    delivery_errors = []
    try:
        # Step 6: Create Kafka producer
        producer = make_producer(profile)

        # Step 7: Connect to PostgreSQL
        conn = pg_connect()

        # Step 8: Create a server-side cursor
        cur = conn.cursor(name="extract_cursor")
        cur.itersize = 10000

        # Step 9: Build incremental extraction query
        query = f"""
            SELECT {', '.join(SELECT_COLS)}
            FROM {config.SRC_TABLE}
            WHERE trip_id > %s
        """

        params = [offset]

        if limit is not None:
            query += " AND trip_id <= %s"
            params.append(offset + limit)

        query += " ORDER BY trip_id ASC"

        cur.execute(query, tuple(params))

        # Get database column names for converting tuples into dictionaries
        column_names = SELECT_COLS

        # Step 10: Extract and publish records
        for record in cur:

            row = dict(zip(column_names, record))

            # Track the current source record
            last_trip_id = row["trip_id"]

            # Convert database row into JSON
            payload = row_to_json(row)

            # Kafka message key
            message_key = row["trip_key"]

            # Publish original message
            future = producer.send(
                config.TOPIC_TRIPS,
                key=message_key,
                value=payload
            )

            future.add_errback(delivery_errors.append)

            unique_count += 1

            # Simulate at-least-once delivery through duplicates
            if rng.random() < config.DUPLICATE_FRACTION:

                duplicate_future = producer.send(
                    config.TOPIC_TRIPS,
                    key=message_key,
                    value=payload
                )

                duplicate_future.add_errback(delivery_errors.append)

                duplicate_count += 1

            # Simulate upstream data corruption
            if rng.random() < config.CORRUPT_FRACTION:

                corrupted_payload = corrupt(payload, rng)

                corrupt_future = producer.send(
                    config.TOPIC_TRIPS,
                    key=message_key,
                    value=corrupted_payload
                )

                corrupt_future.add_errback(delivery_errors.append)

                corrupt_count += 1

            # Log progress every 100,000 source records
            if unique_count % 100000 == 0:
                log.info(
                    f"Progress: {unique_count:,} unique trips processed. "
                    f"Last trip_id: {last_trip_id}"
                )

        # Step 11: Wait for all pending Kafka messages
        producer.flush()

        # Check whether any asynchronous deliveries failed
        if delivery_errors:
            raise RuntimeError(
                f"{len(delivery_errors)} Kafka message deliveries failed. "
                f"First error: {delivery_errors[0]}"
            )

        # Close producer after successful delivery
        producer.close()
        producer = None

        # Step 12: Persist checkpoint only after successful publishing
        write_producer_offset(last_trip_id)

    finally:
        # Step 13: Clean up resources
        if producer is not None:
            producer.close()

        if cur is not None:
            cur.close()

        if conn is not None:
            conn.close()

    # Step 14: Calculate final statistics
    elapsed = time.time() - start_time

    total_count = unique_count + duplicate_count + corrupt_count

    throughput = (
        unique_count / elapsed if elapsed > 0 else 0
    )

    stats = {
        "unique": unique_count,
        "duplicates": duplicate_count,
        "corrupt": corrupt_count,
        "total": total_count,
        "seconds": round(elapsed, 2),
        "throughput_rps": round(throughput, 2),
        "last_trip_id": last_trip_id,
    }

    log.info(
        f"PRODUCER COMPLETE | "
        f"Unique: {unique_count:,} | "
        f"Duplicates: {duplicate_count:,} | "
        f"Corrupt: {corrupt_count:,} | "
        f"Total: {total_count:,} | "
        f"Time: {elapsed:.2f}s | "
        f"Throughput: {throughput:.2f} records/sec"
    )

    return stats




def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default=config.ACTIVE_PROFILE, choices=["v1", "v2"])
    ap.add_argument("--limit", type=int, default=None,
                    help="max trips to publish this run (default: all remaining)")
    ap.add_argument("--reset", action="store_true",
                    help="reset producer offset to 0 before publishing")
    a = ap.parse_args()
    stats = run(a.profile, a.limit, a.reset)
    (config.CHECKPOINT_DIR / "producer_stats.json").write_text(json.dumps(stats, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
