"""
run_pipeline.py — end-to-end orchestrator for the NYC Taxi streaming pipeline.

Runs every stage in order and fails fast on the first error:

    [0] load source     PostgreSQL taxi_src.trips + zones        (--load-source)
    [1] produce         PostgreSQL → Kafka          (incremental, batched)
    [2] consume         Kafka → Bronze              (raw landing zone)
    [3] bronze→silver   schema/quarantine/dedup     (Structured Streaming)
    [4] load fact       Silver → Postgres fact      (foreachBatch + COPY)
    [5] silver→gold     broadcast join + aggregates (Parquet + Postgres)
    [6] validate        cross-layer reconciliation  (writes report)

In production stages [1] and [2] run as long-lived concurrent services; for a
deterministic, verifiable capstone run we produce the bounded slice first, then drain
it — the layer counts reconcile exactly either way.

Run:  python run_pipeline.py --profile v2 --load-source [--limit N]
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import time

import config
from streaming_utils import get_logger, ensure_topic

log = get_logger("run_pipeline")
PY = sys.executable


def stage(title: str, args: list[str]) -> None:
    """
    Run a named pipeline stage as a subprocess and exit if it fails.

    TODO:
    - Log the stage title as it begins.
    - Record the start time.
    - Run subprocess.run([PY, *args], cwd=config.BASE_DIR).
    - If the return code is non-zero, log an error and sys.exit() with that code.
    - On success, log the stage title and elapsed time.
    """
    #Beginning the pipeline
    log.info("Starting stage: %s", title)

    #Recording start time
    start_time = time.perf_counter()

    #Running subprocess.run 
    result = subprocess.run(
        [PY, *args],
        cwd=config.BASE_DIR
    )

    elapsed = time.perf_counter() - start_time

    #Logging failure case
    if result.returncode != 0:
        log.error(
            "Stage '%s' failed with exit code %s after %.2f seconds",
            title,
            result.returncode,
            elapsed
        )

        sys.exit(result.returncode)

    #Success logging title and elapsed time
    log.info(
        "Stage '%s' completed successfully in %.2f seconds",
        title,
        elapsed
    )


def clean_lake() -> None:
    """
    Remove and recreate all lake directories before a fresh pipeline run.

    TODO:
    - Use shutil.rmtree(ignore_errors=True) followed by mkdir(parents=True, exist_ok=True)
      for bronze, silver, gold, quarantine, and checkpoint directories.
    - Log that the lake has been cleaned.
    """
    lake_directories = [
        config.BRONZE_DIR,
        config.SILVER_DIR,
        config.GOLD_DIR,
        config.QUARANTINE_DIR,
        config.CHECKPOINT_DIR
    ]

    for directory in lake_directories:

        shutil.rmtree(directory, ignore_errors=True)

        directory.mkdir(
            parents=True,
            exist_ok=True
        )

    log.info("Data lake directories cleaned and recreated successfully")



def main() -> int:
    """
    Parse arguments, set up the environment, and run all pipeline stages in order.

    TODO:
    - Accept: --profile (v1/v2), --limit (int), --load-source (flag), --keep-lake (flag).
    - Log the pipeline header with the active profile.
    - If --load-source is set, run stage [0] (00_load_source.py).
    - Unless --keep-lake is set, call clean_lake().
    - Call ensure_topic(log) to create the Kafka topic if needed.
    - Run stages [1] through [6] in order, passing the appropriate script name and flags.
      For the producer, pass --reset and --limit if provided.
    - Log the total elapsed time and return 0.
    """

    parser = argparse.ArgumentParser(
        description="NYC Taxi end-to-end streaming pipeline"
    )

    parser.add_argument(
        "--profile",
        choices=["v1", "v2"],
        default="v2",
        help="Pipeline execution profile"
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of source trips to produce"
    )

    parser.add_argument(
        "--load-source",
        action="store_true",
        help="Reload source PostgreSQL tables before running"
    )

    parser.add_argument(
        "--keep-lake",
        action="store_true",
        help="Keep existing lake data and checkpoints"
    )

    args = parser.parse_args()

    #Recording start time 
    pipeline_start = time.perf_counter()

    log.info("=" * 60)
    log.info("NYC TAXI STREAMING PIPELINE")
    log.info("Active profile: %s", args.profile)
    log.info("=" * 60)

    #load source PostgreSQL data
    if args.load_source:
        stage(
            "[0] Load source PostgreSQL",
            ["00_load_source.py"]
        )

    # 4. Clean the lake unless --keep-lake is specified
    if not args.keep_lake:
        log.info("Preparing a fresh data lake")
        clean_lake()
    else:
        log.info("Keeping existing lake data and checkpoints")

    # 5. Ensure Kafka topic exists
    ensure_topic(log)

    # 6. Stage [1]: PostgreSQL → Kafka
    producer_args = [
        "kafka_producer.py",
        "--profile", args.profile,
        "--reset"
    ]

    if args.limit is not None:
        producer_args.extend([
            "--limit", str(args.limit)
        ])

    stage("[1] Produce PostgreSQL → Kafka", producer_args)

    # 7. Stage [2]: Kafka → Bronze
    stage(
        "[2] Consume Kafka → Bronze",
        ["kafka_consumer.py"]
    )

    # 8. Stage [3]: Bronze → Silver
    stage(
        "[3] Bronze → Silver",
        [
            "spark_bronze_to_silver.py",
            "--profile", args.profile,
            "--once"
        ]
    )

    # 9. Stage [4]: Silver → PostgreSQL fact table
    stage(
        "[4] Load Silver → PostgreSQL fact",
        [
            "load_to_postgres.py",
            "--profile", args.profile
        ]
    )

    # 10. Stage [5]: Silver → Gold
    stage(
        "[5] Silver → Gold",
        [
            "spark_silver_to_gold.py",
            "--profile", args.profile
        ]
    )

   #Validating the pipeline
    stage(
        "[6] Validate pipeline",
        ["validate.py"]
    )

    #Logging total execution time
    total_elapsed = time.perf_counter() - pipeline_start

    log.info("=" * 60)
    log.info("NYC TAXI PIPELINE COMPLETED SUCCESSFULLY")
    log.info("Total execution time: %.2f seconds", total_elapsed)
    log.info("=" * 60)

    return 0


if __name__ == "__main__":
    sys.exit(main())
