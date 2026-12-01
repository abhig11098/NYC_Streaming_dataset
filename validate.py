"""
validate.py — data-quality validation across the Bronze / Silver / Gold layers.

Reconciles record counts end-to-end (source → Bronze → Silver + Quarantine → Postgres
fact → Gold), runs rule-based quality assertions on the Silver layer, and surfaces the
Kafka monitoring signals (consumer lag, offsets, throughput) captured during the run.
Writes validation_report.md and exits non-zero if any hard assertion fails.

Run:  python validate.py
"""
from __future__ import annotations

import glob
import json
import sys

import pandas as pd

import config
from streaming_utils import get_logger, pg_connect, df_to_md

log = get_logger("validate")


def count_lines(pattern: str) -> int:
    """
    Count total lines across all files matching the given glob pattern.

    TODO:
    - Use glob.glob() with recursive=True to find all matching files.
    - Open each file and count lines (one JSON record per line).
    - Return the total across all files.
    """
    files = glob.glob(pattern, recursive=True)
    total_lines = 0 #Initialize counter

    #Iterate thorough each matched file and update total_lines
    for file_path in files:
        with open(file_path, "r", encoding="utf-8") as file:
            total_lines += sum(1 for line in file)

    return total_lines
    
def parquet_count(path: str) -> int:
    """
    Count total rows across all Parquet files under the given directory path.

    TODO:
    - Use glob.glob() to find all .parquet files recursively under path.
    - Return 0 if no files are found.
    - Import pyarrow.parquet lazily and sum metadata.num_rows for each file.
    - Return the total row count.
    """

    #Finding all parquet files recursively
    files = glob.glob(
        f"{path}/**/*.parquet",
        recursive=True
    )

    if not files:
        return 0

    import pyarrow.parquet as pq

    total_rows = 0

    for file_path in files:
        parquet_file = pq.ParquetFile(file_path)
        total_rows += parquet_file.metadata.num_rows

    # Step 5: Return total row count
    return total_rows



   

def pg_count(cur, table: str) -> int:
    """Execute SELECT count(*) FROM table and return the integer result."""

    from psycopg2 import sql
    query = sql.SQL("SELECT COUNT(*) FROM {}").format(
        sql.Identifier(*table.split("."))
    )
    cur.execute(query)
    result = cur.fetchone()

    return int(result[0])

def load_stats(name: str) -> dict:
    """
    Load a JSON stats file from the checkpoint directory.

    TODO:
    - Build the path as config.CHECKPOINT_DIR / name.
    - Return the parsed JSON dict if the file exists, otherwise return {}.
    """
    file_path = config.CHECKPOINT_DIR / name

    if not file_path.exists():
        return {}
    with open(file_path, "r", encoding="utf-8") as file:
        stats = json.load(file)

    return stats

def main() -> int:
    """
    Run cross-layer validation and write validation_report.md.

    TODO:
    - Load producer and consumer stats using load_stats().
    - Open a PostgreSQL connection and count rows in:
        config.SRC_TABLE, fact_trips, gold_borough_hourly, gold_zone_flows,
        gold_payment_daily.
    - Count Bronze records (JSON lines), Silver records (Parquet rows), and
      Quarantine records (JSON lines).
    - Build a counts DataFrame with Layer and Records columns.

    Reconciliation:
    - Compute dups_removed = bronze - silver - quarantine.
    - Check that silver + quarantine <= bronze and dups_removed >= 0.

    Silver quality assertions (using pd.read_parquet on config.SILVER_DIR):
    - No null business key (trip_key).
    - No duplicate business key.
    - No null pickup location (PULocationID).
    - No negative fares (fare_amount).
    - No null passenger_count (after fillna).
    - Silver row count <= source row count.
    - fact_trips row count == Silver row count.
    - Conservation equation holds (recon_ok).

    Kafka monitoring:
    - Build a kafka_df with producer throughput, consumer throughput, final lag,
      partition count, and end offsets from the loaded stats.

    Report:
    - Build a Markdown report with four sections: layer counts, reconciliation equation,
      Silver quality check results (PASS/FAIL per check), Kafka monitoring.
    - Write it to config.REPORT_DIR / "validation_report.md".
    - Log each check result and the overall PASS/FAIL status.
    - Return 0 if all checks pass, 1 otherwise.
    """
    producer_stats = load_stats("producer_stats.json")
    consumer_stats = load_stats("consumer_stats.json")

    log.info("Loaded producer and consumer statistics.")

    conn = pg_connect()

    try:
        with conn.cursor() as cur:
            source_count = pg_count(cur, config.SRC_TABLE)
            fact_count = pg_count(
                cur, f"{config.DW_SCHEMA}.fact_trips"
            )

            borough_count = pg_count(
                cur, f"{config.DW_SCHEMA}.gold_borough_hourly"
            )

            zone_flow_count = pg_count(
                cur, f"{config.DW_SCHEMA}.gold_zone_flows"
            )

            payment_count = pg_count(
                cur, f"{config.DW_SCHEMA}.gold_payment_daily"
            )

    finally:
        conn.close()

    #Counting records across bronze, silver and quarantine
    bronze_count = count_lines(
        str(config.BRONZE_DIR / "**" / "*.json")
    )

    silver_count = parquet_count(str(config.SILVER_DIR))

    quarantine_count = count_lines(
        str(config.QUARANTINE_DIR / "**" / "*.json")
    )

    #Build Layer counts df
    counts_df = pd.DataFrame([
        {"Layer": "PostgreSQL Source", "Records": source_count},
        {"Layer": "Bronze", "Records": bronze_count},
        {"Layer": "Silver", "Records": silver_count},
        {"Layer": "Quarantine", "Records": quarantine_count},
        {"Layer": "Fact Trips", "Records": fact_count},
        {"Layer": "Gold Borough Hourly", "Records": borough_count},
        {"Layer": "Gold Zone Flows", "Records": zone_flow_count},
        {"Layer": "Gold Payment Daily", "Records": payment_count},
    ])

    #Reconcillation checks
    dups_removed = bronze_count - silver_count - quarantine_count

    reconciliation_checks = {
        "Silver + Quarantine <= Bronze":
            silver_count + quarantine_count <= bronze_count,

        "Duplicates removed >= 0":
            dups_removed >= 0,
    }

    recon_ok = all(reconciliation_checks.values())

    #Loading silver data quality validation

    silver_df = pd.read_parquet(config.SILVER_DIR)

    required_columns = [
        "trip_key",
        "PULocationID",
        "fare_amount",
        "passenger_count",
    ]

    missing_columns = [
        col for col in required_columns
        if col not in silver_df.columns
    ]

    #Silver qualiy assertions

    if not missing_columns:

        # Check 1: No null business keys
        no_null_business_key = (
            silver_df["trip_key"].notna().all()
        )

        # Check 2: No duplicate business keys
        no_duplicate_business_key = (
            not silver_df["trip_key"].duplicated().any()
        )

        # Check 3: No null pickup locations
        no_null_pickup_location = (
            silver_df["PULocationID"].notna().all()
        )

        # Check 4: No negative fares
        no_negative_fares = (
            not (silver_df["fare_amount"] < 0).any()
        )

        # Check 5: No null passenger counts after fillna
        silver_df["passenger_count"] = (
            silver_df["passenger_count"].fillna(
                config.NULLABLE_FILL["passenger_count"]
            )
        )

        no_null_passenger_count = (
            silver_df["passenger_count"].notna().all()
        )

    else:
        no_null_business_key = False
        no_duplicate_business_key = False
        no_null_pickup_location = False
        no_negative_fares = False
        no_null_passenger_count = False

        log.error(
            f"Missing required Silver columns: {missing_columns}"
        )

    silver_not_exceed_source = silver_count <= source_count

    fact_matches_silver = fact_count == silver_count
    conservation_holds = recon_ok

    quality_checks = {
        "No null business key": no_null_business_key,
        "No duplicate business key": no_duplicate_business_key,
        "No null pickup location": no_null_pickup_location,
        "No negative fares": no_negative_fares,
        "No null passenger count after fillna":
            no_null_passenger_count,
        "Silver count <= Source count":
            silver_not_exceed_source,
        "fact_trips count == Silver count":
            fact_matches_silver,
        "Conservation equation holds": conservation_holds,
    }

    producer_throughput = producer_stats.get(
        "throughput_rps", 0
    )

    consumer_throughput = consumer_stats.get(
        "throughput_rps", 0
    )

    final_lag = consumer_stats.get("total_lag", 0)

    partition_count = consumer_stats.get("partitions", 0)

    end_offsets = consumer_stats.get("end_offsets", {})

    kafka_df = pd.DataFrame([
        {
            "Metric": "Producer Throughput",
            "Value": producer_throughput
        },
        {
            "Metric": "Consumer Throughput",
            "Value": consumer_throughput
        },
        {
            "Metric": "Final Lag",
            "Value": final_lag
        },
        {
            "Metric": "Partition Count",
            "Value": partition_count
        },
        {
            "Metric": "End Offsets",
            "Value": json.dumps(end_offsets)
        },
    ])

    all_checks = {
        **reconciliation_checks,
        **quality_checks,
    }

    for check_name, passed in all_checks.items():

        status = "PASS" if passed else "FAIL"

        if passed:
            log.info(f"[{status}] {check_name}")
        else:
            log.error(f"[{status}] {check_name}")

    overall_pass = all(all_checks.values())

    def markdown_table(df):
        """Convert a DataFrame into a Markdown table."""

        headers = list(df.columns)

        lines = [
            "| " + " | ".join(headers) + " |",
            "| " + " | ".join(["---"] * len(headers)) + " |",
        ]

        for _, row in df.iterrows():
            values = [str(value) for value in row.tolist()]
            lines.append("| " + " | ".join(values) + " |")

        return "\n".join(lines)

    report = f"""# NYC Taxi Pipeline Validation Report

## 1. Layer Counts

{markdown_table(counts_df)}

## 2. Reconciliation Equation

Bronze = Silver + Quarantine + Duplicates Removed

- Bronze records: {bronze_count:,}
- Silver records: {silver_count:,}
- Quarantine records: {quarantine_count:,}
- Duplicates removed: {dups_removed:,}

Reconciliation equation:

{bronze_count:,} = {silver_count:,} + {quarantine_count:,} + {dups_removed:,}

Overall reconciliation: {"PASS" if recon_ok else "FAIL"}



{markdown_table(pd.DataFrame([
    {"Check": name, "Status": "PASS" if passed else "FAIL"}
    for name, passed in reconciliation_checks.items()
]))}



{markdown_table(pd.DataFrame([
    {"Check": name, "Status": "PASS" if passed else "FAIL"}
    for name, passed in quality_checks.items()
]))}



{markdown_table(kafka_df)}

---

## Overall Pipeline Status

**{"PASS" if overall_pass else "FAIL"}**
"""

   

    report_path = config.REPORT_DIR / "validation_report.md"

    report_path.write_text(report, encoding="utf-8")

    log.info(f"Validation report written to: {report_path}")

    log.info(
        f"OVERALL VALIDATION STATUS: "
        f"{'PASS' if overall_pass else 'FAIL'}"
    )

    
    return 0 if overall_pass else 1







if __name__ == "__main__":
    sys.exit(main())
