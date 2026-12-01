"""
kafka_consumer.py — Kafka → Bronze (raw immutable landing zone).

Subscribes to the trips topic and writes every message EXACTLY as received into the
Bronze layer as newline-delimited JSON, partitioned by ingestion date
(bronze_data/year=YYYY/month=MM/day=DD/). The consumer performs no parsing or validation —
that is deliberately Spark's job downstream — so corrupt messages land in Bronze too
and are quarantined later.

Records are flushed in batches (by size or by a short idle timeout) to keep file
sizes healthy and avoid the small-files problem. Consumer lag, offsets and throughput
are reported for the Kafka-monitoring requirement.

Run:  python kafka_consumer.py [--max-idle 8] [--flush-every 20000]
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import config
from streaming_utils import get_logger


log = get_logger("consumer")


def make_consumer():
    """
    Create and return a KafkaConsumer subscribed to the trips topic.
    """
    # Import KafkaConsumer lazily
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id=config.CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        
        value_deserializer=lambda x: x.decode("utf-8"),
        max_poll_records=2000
    )

    # Subscribe to trips topic
    consumer.subscribe([config.TOPIC_TRIPS])

    return consumer

def bronze_path(ts: datetime) -> Path:
    """
    Return the Bronze partition directory for the given timestamp,
    creating it if needed.
    """

    path = (
        Path(config.BRONZE_DIR)
        / f"year={ts.year}"
        / f"month={ts.month:02d}"
        / f"day={ts.day:02d}"
    )

    path.mkdir(parents=True, exist_ok=True)

    return path

def flush(buffer: list[str], seq: int) -> int:
    """
    Write the buffered messages to a Bronze JSON file and return the next sequence number.

    TODO:
    - Return seq unchanged if buffer is empty.
    - Generate a UTC timestamp for the current moment.
    - Build a filename under bronze_path(now) using the format:
      part-HHMMSS-NNNNN.json  (time + zero-padded seq).
    - Write the buffer as newline-delimited JSON (join with "\n", add trailing newline).
    - Log the file path (relative to bronze_data's parent for readability).
    - Return seq + 1.
    """
    if not buffer:
        return seq
    now = datetime.now(timezone.utc)
    directory = bronze_path(now)
    filename = f"part-{now.strftime('%H%M%S')}-{seq:05d}.json"
    file_path = directory / filename

    # 6. Write newline-delimited JSON
    file_path.write_text(
        "\n".join(buffer) + "\n",
        encoding="utf-8"
    )

    # 7. Log relative file path
    print(file_path.relative_to(Path(config.BRONZE_DIR).parent))

    # 8. Return next sequence number
    return seq + 1

def lag_snapshot(consumer) -> dict:
    """
    Compute consumer lag (end offset minus current position) per partition.

    TODO:
    - Import TopicPartition lazily.
    - Get the set of partitions for config.TOPIC_TRIPS; return a zero-lag dict if empty.
    - Fetch end_offsets for all TopicPartitions.
    - For each partition, get the consumer's current position (default 0 on error).
    - Return a dict with keys: partitions (count), total_lag (int sum),
      end_offsets (dict mapping partition number to end offset).
    """

    from kafka import TopicPartition
    partitions = consumer.partitions_for_topic(config.TOPIC_TRIPS)

    
    if not partitions:
        return {
            "partitions": 0,
            "total_lag": 0,
            "end_offsets": {}
        }

    
    topic_partitions = {
        TopicPartition(config.TOPIC_TRIPS, p) for p in partitions
    }

    end_offsets = consumer.end_offsets(topic_partitions)

    total_lag = 0
    partition_end_offsets = {}

    
    for tp in topic_partitions:

        end_offset = end_offsets.get(tp, 0)

        try:
            current_position = consumer.position(tp)
        except Exception:
            current_position = 0

        lag = max(0, end_offset - current_position)

        total_lag += lag

        partition_end_offsets[tp.partition] = end_offset

    
    return {
        "partitions": len(partitions),
        "total_lag": int(total_lag),
        "end_offsets": partition_end_offsets
    }


def run(max_idle: float, flush_every: int) -> dict:
    """
    Consume Kafka messages and write them to the Bronze NDJSON layer.

    - Poll Kafka continuously.
    - Buffer incoming messages.
    - Flush records to Bronze when the buffer reaches flush_every.
    - Commit Kafka offsets only after successful Bronze writes.
    - Stop after the configured idle timeout.
    - Capture consumer lag and throughput statistics.
    """

    if flush_every <= 0:
        raise ValueError("flush_every must be greater than zero")

    if max_idle <= 0:
        raise ValueError("max_idle must be greater than zero")

    logger = log

    # Create Kafka consumer
    consumer = make_consumer()
    logger.info("Subscribed to topic: %s", config.TOPIC_TRIPS)

    buffer = []
    consumed = 0
    files = 0
    seq = 1

    start_time = time.monotonic()
    last_message_time = start_time

    try:
        # Continuously poll Kafka
        while True:

            records = consumer.poll(timeout_ms=1000)

            # Process all records returned by poll()
            if records:

                for topic_partition, messages in records.items():

                    for msg in messages:
                        buffer.append(msg.value)
                        consumed += 1

                # Update the last message received time
                last_message_time = time.monotonic()

                #  Log throughput every 100,000 records
                if consumed // 100000 > (consumed - sum(
                    len(messages) for messages in records.values()
                )) // 100000:

                    elapsed = time.monotonic() - start_time
                    throughput = consumed / elapsed if elapsed > 0 else 0

                    logger.info(
                        "Consumed: %d | Throughput: %.2f records/sec",
                        consumed,
                        throughput
                    )

                # Flush buffered messages when threshold is reached
                if len(buffer) >= flush_every:

                    seq = flush(buffer, seq)
                    buffer.clear()
                    files += 1

                    logger.info(
                        "Bronze flush completed. Files written: %d",
                        files
                    )

                    # Commit offsets only after successful Bronze write
                    consumer.commit()

            # Check idle time after every poll
            idle = time.monotonic() - last_message_time

            if consumed > 0 and idle >= max_idle:
                logger.info(
                    "Maximum idle time reached. Stopping consumer."
                )
                break

            if consumed == 0 and idle >= max_idle * 2:
                logger.warning(
                    "No messages received. Stopping consumer."
                )
                break

        # Flush remaining buffered messages
        if buffer:

            seq = flush(buffer, seq)
            buffer.clear()
            files += 1

            logger.info(
                "Final Bronze flush completed. Files written: %d",
                files
            )

        #  Commit remaining consumed offsets
        consumer.commit()

        # Capture consumer lag
        lag = lag_snapshot(consumer)

    finally:
        # Always close the consumer
        consumer.close()

    # Calculate final statistics
    seconds = time.monotonic() - start_time

    throughput_rps = (
        consumed / seconds if seconds > 0 else 0
    )

    logger.info(
        "Final stats: consumed=%d, files=%d, seconds=%.2f, throughput=%.2f",
        consumed,
        files,
        seconds,
        throughput_rps
    )

    # Return execution statistics
    return {
        "consumed": consumed,
        "files": files,
        "seconds": seconds,
        "throughput_rps": throughput_rps,
        **lag
    }

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-idle", type=float, default=8.0,
                    help="seconds of silence before the consumer stops")
    ap.add_argument("--flush-every", type=int, default=20000,
                    help="records buffered before a Bronze file is written")
    a = ap.parse_args()
    stats = run(a.max_idle, a.flush_every)
    (config.CHECKPOINT_DIR / "consumer_stats.json").write_text(json.dumps(stats, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
