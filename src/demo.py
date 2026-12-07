from __future__ import annotations

import argparse
import os
import sys
import time
from typing import Any

from pymongo import MongoClient


def backfill_is_complete(
    telemetry_collection: Any,
    report_collection: Any,
    run_id: str,
    expected_cycles: int,
) -> bool:
    reports = list(
        report_collection.find(
            {"run_id": run_id},
            {"_id": 0, "cycle_number": 1, "published_messages": 1},
        )
    )
    if len(reports) != expected_cycles:
        return False
    cycle_numbers = set()
    published_messages = 0
    for report in reports:
        cycle_number = report.get("cycle_number")
        count = report.get("published_messages")
        if (
            not isinstance(cycle_number, int)
            or isinstance(cycle_number, bool)
            or cycle_number < 0
            or not isinstance(count, int)
            or isinstance(count, bool)
            or count < 0
        ):
            raise ValueError("stored backfill reports contain invalid counts")
        cycle_numbers.add(cycle_number)
        published_messages += count
    if cycle_numbers != set(range(expected_cycles)):
        return False
    return (
        telemetry_collection.count_documents({"run_id": run_id})
        == published_messages
    )


def wait_for_backfill(
    telemetry_collection: Any,
    report_collection: Any,
    run_id: str,
    expected_cycles: int,
    timeout_seconds: int = 300,
    poll_interval_seconds: float = 2,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while True:
        if backfill_is_complete(
            telemetry_collection,
            report_collection,
            run_id=run_id,
            expected_cycles=expected_cycles,
        ):
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"MongoDB did not store all {expected_cycles} backfill cycles "
                f"for run {run_id!r} within {timeout_seconds} seconds"
            )
        time.sleep(poll_interval_seconds)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wait for simulator backfill storage")
    parser.add_argument("--wait-for-backfill-days", type=int, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    if args.wait_for_backfill_days <= 0 or args.wait_for_backfill_days > 7:
        parser.error("--wait-for-backfill-days must be between one and seven")

    client = MongoClient(
        host=os.getenv("MONGO_HOST", "mongodb"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.environ["MONGO_INITDB_ROOT_USERNAME"],
        password=os.environ["MONGO_INITDB_ROOT_PASSWORD"],
        authSource=os.getenv("MONGO_AUTH_SOURCE", "admin"),
        serverSelectionTimeoutMS=2000,
        connectTimeoutMS=2000,
    )
    try:
        database = client[os.getenv("MONGO_DATABASE", "pid_raw")]
        wait_for_backfill(
            database[os.getenv("MONGO_COLLECTION", "telemetry_raw")],
            database[
                os.getenv("MONGO_INJECTION_REPORT_COLLECTION", "injection_reports")
            ],
            run_id="backfill-v1",
            expected_cycles=args.wait_for_backfill_days * 24 * 60,
            timeout_seconds=args.timeout_seconds,
        )
    finally:
        client.close()
    print("Backfill telemetry and injection reports are stored in MongoDB.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
