from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

import mysql.connector
import pandas as pd
from pymongo import ASCENDING, MongoClient

from src.master_data import connect_mysql, read_master_data
from src.warehouse import load_star_schema


TELEMETRY_COLUMNS = (
    "device_id",
    "run_id",
    "cycle_number",
    "device_type",
    "rack_id",
    "event_time",
    "ingestion_time",
    "cpu_pct",
    "mem_pct",
    "inlet_temp_c",
    "outlet_temp_c",
    "supply_temp_c",
    "fan_rpm",
    "sequence",
    "uptime_s",
    "power_kw",
    "current_a",
    "source_unit",
    "unit",
    "counter_reset",
    "unit_inconsistent",
    "heartbeat_gap",
    "heartbeat_gap_seconds",
    "quality_flags",
)

INJECTION_TYPES = {
    "counter_reset": "counter_reset",
    "unit_inconsistent": "fahrenheit",
    "heartbeat_missing": "heartbeat_missing",
}

NUMERIC_FIELDS = (
    "cpu_pct",
    "mem_pct",
    "inlet_temp_c",
    "outlet_temp_c",
    "supply_temp_c",
    "fan_rpm",
    "sequence",
    "uptime_s",
    "power_kw",
    "current_a",
)
TEMPERATURE_FIELDS = ("inlet_temp_c", "outlet_temp_c", "supply_temp_c")
STAGING_BATCH_SIZE = 1000


@dataclass(frozen=True)
class ETLBatchResult:
    records: pd.DataFrame
    quality_report: dict[str, Any]


def process_telemetry_batch(
    raw_records: Iterable[dict[str, Any]],
    injection_reports: Iterable[dict[str, Any]],
    master_data: dict[str, list[dict[str, Any]]],
    start_time: datetime,
    end_time: datetime,
    report_id: str | None = None,
) -> ETLBatchResult:
    start = _as_utc_timestamp(start_time, "start_time")
    end = _as_utc_timestamp(end_time, "end_time")
    if start > end:
        raise ValueError("start_time must not be after end_time")

    active_devices = _active_devices(master_data)
    heartbeat_timeout = _heartbeat_timeout(master_data)
    raw_records = list(raw_records)
    in_window_records = []
    for message in raw_records:
        if not isinstance(message, dict):
            continue
        message_time = pd.to_datetime(
            message.get("timestamp"),
            utc=True,
            errors="coerce",
        )
        if not pd.isna(message_time) and start <= message_time <= end:
            in_window_records.append(message)
    reports = _validated_reports(
        injection_reports,
        start,
        end,
        allow_overlapping_runs=all(
            _has_run_identity(message) for message in in_window_records
        ),
    )
    if not reports:
        raise ValueError("no valid simulator injection reports found in the ETL window")

    rows: list[dict[str, Any]] = []
    rejected_records = 0
    outside_window_records = 0
    for message in raw_records:
        if not isinstance(message, dict):
            rejected_records += 1
            continue
        message_time = pd.to_datetime(
            message.get("timestamp"),
            utc=True,
            errors="coerce",
        )
        if pd.isna(message_time):
            rejected_records += 1
            continue
        if not start <= message_time <= end:
            outside_window_records += 1
            continue
        normalized = _normalize_message(message, start, end, active_devices)
        if normalized is None:
            rejected_records += 1
        else:
            rows.append(normalized)

    frame = pd.DataFrame(rows, columns=TELEMETRY_COLUMNS)
    if not frame.empty:
        frame = _deduplicate_telemetry(frame)
        run_start_times = {
            report["simulated_at"]
            for report in reports
            if report["cycle_number"] == 0
        }
        frame = _detect_counter_resets(frame, run_start_times)
        heartbeat_captured, heartbeat_unverified = _detect_heartbeat_gaps(
            frame,
            reports,
            active_devices,
            heartbeat_timeout,
        )
    else:
        heartbeat_captured = 0
        heartbeat_unverified = [report["report_id"] for report in reports]

    injected_counts = {
        category: sum(report["injected"][source] for report in reports)
        for category, source in INJECTION_TYPES.items()
    }
    captured_counts = {
        "counter_reset": int(frame["counter_reset"].sum()) if not frame.empty else 0,
        "unit_inconsistent": int(frame["unit_inconsistent"].sum()) if not frame.empty else 0,
        "heartbeat_missing": heartbeat_captured,
    }
    report = {
        "report_id": report_id or str(uuid.uuid4()),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "simulator_runs": sorted({row["run_id"] for row in reports}),
        "injection_report_count": len(reports),
        "telemetry_records_loaded": len(frame),
        "telemetry_records_rejected": rejected_records,
        "telemetry_records_outside_window": outside_window_records,
        "heartbeat_unverified_report_ids": heartbeat_unverified,
        "heartbeat_capture_method": (
            "Active-device gaps are matched to simulator ticks only when the "
            "observed telemetry count equals published_messages and the device "
            "gap exceeds the MySQL heartbeat_timeout threshold."
        ),
        "injections": {
            category: {
                "inserted": injected_counts[category],
                "captured": captured_counts[category],
            }
            for category in INJECTION_TYPES
        },
        "heartbeat_timeout_seconds": heartbeat_timeout,
    }
    return ETLBatchResult(records=frame, quality_report=report)


def run_etl_job(
    start_time: datetime,
    end_time: datetime,
    raw_telemetry_collection: Any,
    injection_report_collection: Any,
    master_connection: Any,
    warehouse_connection: Any,
    quality_report_collection: Any,
    job_id: str | None = None,
) -> ETLBatchResult:
    start = _as_utc_timestamp(start_time, "start_time")
    end = _as_utc_timestamp(end_time, "end_time")
    if start > end:
        raise ValueError("start_time must not be after end_time")
    raw_telemetry_collection.create_index([("timestamp", ASCENDING)])
    injection_report_collection.create_index([("simulated_at", ASCENDING)])
    raw_records = _read_mongo_window(raw_telemetry_collection, "timestamp", start, end)
    injection_reports = _read_mongo_window(
        injection_report_collection,
        "simulated_at",
        start,
        end,
    )
    master_data = read_master_data(master_connection)
    result = process_telemetry_batch(
        raw_records,
        injection_reports,
        master_data,
        start.to_pydatetime(),
        end.to_pydatetime(),
        report_id=job_id,
    )
    write_warehouse_staging(warehouse_connection, result.records)
    load_star_schema(
        warehouse_connection,
        result.records,
        master_data,
        start.to_pydatetime(),
        end.to_pydatetime(),
    )
    write_quality_report(quality_report_collection, result.quality_report)
    return result


def _read_mongo_window(
    collection: Any,
    timestamp_field: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
) -> list[dict[str, Any]]:
    query = {
        timestamp_field: {
            "$gte": start.floor("s").strftime("%Y-%m-%dT%H:%M:%SZ"),
            "$lte": end.ceil("s").strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
    }
    return list(collection.find(query, {"_id": 0}))


def write_warehouse_staging(connection: Any, records: pd.DataFrame) -> None:
    create_table = """
        CREATE TABLE IF NOT EXISTS telemetry_etl_stage (
            device_id VARCHAR(64) NOT NULL,
            device_type VARCHAR(16) NOT NULL,
            rack_id VARCHAR(32) NOT NULL,
            event_time DATETIME(6) NOT NULL,
            ingestion_time DATETIME(6) NULL,
            cpu_pct DOUBLE NULL,
            mem_pct DOUBLE NULL,
            inlet_temp_c DOUBLE NULL,
            outlet_temp_c DOUBLE NULL,
            supply_temp_c DOUBLE NULL,
            fan_rpm DOUBLE NULL,
            sequence_value DOUBLE NULL,
            uptime_s DOUBLE NULL,
            power_kw DOUBLE NULL,
            current_a DOUBLE NULL,
            source_unit VARCHAR(16) NULL,
            unit VARCHAR(16) NULL,
            counter_reset BOOLEAN NOT NULL,
            unit_inconsistent BOOLEAN NOT NULL,
            heartbeat_gap BOOLEAN NOT NULL,
            heartbeat_gap_seconds DOUBLE NULL,
            quality_flags JSON NOT NULL,
            run_id VARCHAR(64) NULL,
            cycle_number BIGINT NULL,
            PRIMARY KEY (device_id, event_time),
            INDEX idx_telemetry_stage_rack_time (rack_id, event_time)
        ) ENGINE=InnoDB
    """
    columns = (
        "device_id",
        "device_type",
        "rack_id",
        "event_time",
        "ingestion_time",
        "cpu_pct",
        "mem_pct",
        "inlet_temp_c",
        "outlet_temp_c",
        "supply_temp_c",
        "fan_rpm",
        "sequence_value",
        "uptime_s",
        "power_kw",
        "current_a",
        "source_unit",
        "unit",
        "counter_reset",
        "unit_inconsistent",
        "heartbeat_gap",
        "heartbeat_gap_seconds",
        "quality_flags",
        "run_id",
        "cycle_number",
    )
    update_columns = ", ".join(
        f"{column}=VALUES({column})"
        for column in columns
        if column not in {"device_id", "event_time"}
    )
    insert = (
        f"INSERT INTO telemetry_etl_stage ({', '.join(columns)}) "
        f"VALUES ({', '.join(['%s'] * len(columns))}) "
        f"ON DUPLICATE KEY UPDATE {update_columns}"
    )

    cursor = connection.cursor()
    try:
        cursor.execute(create_table)
        if not records.empty:
            for start in range(0, len(records), STAGING_BATCH_SIZE):
                batch = records.iloc[
                    start : start + STAGING_BATCH_SIZE
                ].to_dict(orient="records")
                rows = [_staging_values(row) for row in batch]
                cursor.executemany(insert, rows)
                connection.commit()
        else:
            connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()


def _staging_values(row: dict[str, Any]) -> tuple[Any, ...]:
    values = []
    for column in (
        "device_id",
        "device_type",
        "rack_id",
        "event_time",
        "ingestion_time",
        "cpu_pct",
        "mem_pct",
        "inlet_temp_c",
        "outlet_temp_c",
        "supply_temp_c",
        "fan_rpm",
        "sequence",
        "uptime_s",
        "power_kw",
        "current_a",
        "source_unit",
        "unit",
        "counter_reset",
        "unit_inconsistent",
        "heartbeat_gap",
        "heartbeat_gap_seconds",
        "quality_flags",
        "run_id",
        "cycle_number",
    ):
        value = row[column]
        if column in ("event_time", "ingestion_time"):
            value = _mysql_datetime(value)
        elif column == "quality_flags":
            value = json.dumps(value, separators=(",", ":"))
        elif _is_missing(value):
            value = None
        elif hasattr(value, "item"):
            value = value.item()
        values.append(value)
    return tuple(values)


def _mysql_datetime(value: Any) -> datetime | None:
    if _is_missing(value):
        return None
    timestamp = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(timestamp):
        return None
    return timestamp.to_pydatetime().replace(tzinfo=None)


def _is_missing(value: Any) -> bool:
    return bool(pd.isna(value)) if pd.api.types.is_scalar(value) else False


def write_quality_report(collection: Any, report: dict[str, Any]) -> None:
    collection.replace_one(
        {"report_id": report["report_id"]},
        report,
        upsert=True,
    )


def read_quality_report(collection: Any, report_id: str) -> dict[str, Any] | None:
    return collection.find_one({"report_id": report_id}, {"_id": 0})


def run_etl_from_env(days: int = 7, job_id: str | None = None) -> ETLBatchResult:
    if days <= 0 or days > 7:
        raise ValueError("ETL window must be between one and seven days")
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=days)

    mongo_client = MongoClient(
        host=os.getenv("MONGO_HOST", "localhost"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.environ["MONGO_INITDB_ROOT_USERNAME"],
        password=os.environ["MONGO_INITDB_ROOT_PASSWORD"],
        authSource=os.getenv("MONGO_AUTH_SOURCE", "admin"),
    )
    master_connection = None
    warehouse_connection = None
    try:
        master_connection = connect_mysql()
        warehouse_connection = mysql.connector.connect(
            host=os.getenv("WAREHOUSE_HOST", "localhost"),
            port=int(os.getenv("WAREHOUSE_PORT", "3308")),
            user=os.environ["WAREHOUSE_USER"],
            password=os.environ["WAREHOUSE_PASSWORD"],
            database=os.getenv("WAREHOUSE_DATABASE", "pid_warehouse"),
        )
        database = mongo_client[os.getenv("MONGO_DATABASE", "pid_raw")]
        quality_collection = database[
            os.getenv("MONGO_QUALITY_REPORT_COLLECTION", "quality_reports")
        ]
        quality_collection.create_index([("report_id", ASCENDING)], unique=True)
        return run_etl_job(
            start,
            end,
            database[os.getenv("MONGO_COLLECTION", "telemetry_raw")],
            database[
                os.getenv("MONGO_INJECTION_REPORT_COLLECTION", "injection_reports")
            ],
            master_connection,
            warehouse_connection,
            quality_collection,
            job_id=job_id,
        )
    finally:
        if warehouse_connection is not None:
            warehouse_connection.close()
        if master_connection is not None:
            master_connection.close()
        mongo_client.close()


def _as_utc_timestamp(value: datetime, field: str) -> pd.Timestamp:
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        raise ValueError(f"{field} must be timezone-aware")
    return timestamp.tz_convert("UTC")


def _active_devices(
    master_data: dict[str, list[dict[str, Any]]],
) -> dict[str, dict[str, Any]]:
    devices = master_data.get("devices")
    if not isinstance(devices, list) or not devices:
        raise ValueError("MySQL master data must include at least one device")
    active = {
        row["device_id"]: row
        for row in devices
        if row.get("is_active", True)
        and isinstance(row.get("device_id"), str)
        and row["device_id"]
    }
    if not active:
        raise ValueError("MySQL master data has no active devices")
    return active


def _heartbeat_timeout(master_data: dict[str, list[dict[str, Any]]]) -> float:
    for threshold in master_data.get("thresholds", []):
        if threshold.get("threshold_key") == "heartbeat_timeout":
            value = float(threshold["threshold_value"])
            if value <= 0:
                raise ValueError("heartbeat_timeout threshold must be positive")
            return value
    raise ValueError("MySQL master data is missing the heartbeat_timeout threshold")


def _validated_reports(
    reports: Iterable[dict[str, Any]],
    start: pd.Timestamp,
    end: pd.Timestamp,
    allow_overlapping_runs: bool = False,
) -> list[dict[str, Any]]:
    validated: dict[str, dict[str, Any]] = {}
    for report in reports:
        if not isinstance(report, dict) or report.get("event_type") != "injection_report":
            raise ValueError("simulator injection report has an invalid event_type")
        report_id = report.get("report_id")
        run_id = report.get("run_id")
        if not isinstance(report_id, str) or not report_id:
            raise ValueError("simulator injection report must include report_id")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("simulator injection report must include run_id")
        for field in ("cycle_number", "published_messages"):
            value = report.get(field)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(
                    f"simulator injection report {field} must be a non-negative integer"
                )
        simulated_at = pd.to_datetime(report.get("simulated_at"), utc=True, errors="coerce")
        if pd.isna(simulated_at):
            raise ValueError("simulator injection report must include a valid simulated_at")
        counts = report.get("injected")
        if not isinstance(counts, dict) or set(counts) != {
            "counter_reset",
            "fahrenheit",
            "heartbeat_missing",
        }:
            raise ValueError("simulator injection report has incomplete injection counts")
        if any(
            not isinstance(value, int) or isinstance(value, bool) or value < 0
            for value in counts.values()
        ):
            raise ValueError("simulator injection counts must be non-negative integers")
        if start <= simulated_at <= end:
            validated[report_id] = {
                **report,
                "simulated_at": simulated_at,
            }
    result = sorted(
        validated.values(),
        key=lambda report: (report["run_id"], report["cycle_number"]),
    )
    run_ranges: dict[str, list[pd.Timestamp]] = {}
    for report in result:
        bounds = run_ranges.setdefault(
            report["run_id"],
            [report["simulated_at"], report["simulated_at"]],
        )
        bounds[0] = min(bounds[0], report["simulated_at"])
        bounds[1] = max(bounds[1], report["simulated_at"])
    run_ids = sorted(run_ranges)
    if not allow_overlapping_runs:
        for index, first_run in enumerate(run_ids):
            first_start, first_end = run_ranges[first_run]
            for second_run in run_ids[index + 1 :]:
                second_start, second_end = run_ranges[second_run]
                if max(first_start, second_start) <= min(first_end, second_end):
                    raise ValueError(
                        "overlapping simulator runs share a time range; telemetry has no run_id "
                        "to attribute injection reports"
                    )
    for run_id in run_ids:
        run_cycles = [
            report["cycle_number"]
            for report in result
            if report["run_id"] == run_id
        ]
        if len(run_cycles) != len(set(run_cycles)):
            raise ValueError(f"simulator run {run_id} has duplicate injection report cycles")
        if any(
            current != previous + 1
            for previous, current in zip(run_cycles, run_cycles[1:])
        ):
            raise ValueError(
                f"simulator run {run_id} is missing injection report cycles; "
                "injected counts would be incomplete"
            )
    return result


def _normalize_message(
    message: dict[str, Any],
    start: pd.Timestamp,
    end: pd.Timestamp,
    active_devices: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    if not isinstance(message, dict):
        return None
    device_id = message.get("device_id")
    master_device = active_devices.get(device_id)
    data = message.get("data")
    if master_device is None or not isinstance(data, dict):
        return None
    if (
        message.get("device_type") != master_device.get("device_type")
        or message.get("rack_id") != master_device.get("rack_id")
    ):
        return None
    run_id = message.get("run_id")
    cycle_number = message.get("cycle_number")
    if (run_id is not None or cycle_number is not None) and not _has_run_identity(
        message
    ):
        return None

    event_time = pd.to_datetime(message.get("timestamp"), utc=True, errors="coerce")
    if pd.isna(event_time) or not start <= event_time <= end:
        return None

    source_unit = data.get("unit")
    has_temperature = any(data.get(field) is not None for field in TEMPERATURE_FIELDS)
    unit_inconsistent = has_temperature and source_unit != "C"
    values = {field: data.get(field) for field in NUMERIC_FIELDS}
    for field in NUMERIC_FIELDS:
        if values[field] is not None:
            try:
                values[field] = float(values[field])
            except (TypeError, ValueError):
                values[field] = None

    if source_unit == "F":
        for field in TEMPERATURE_FIELDS:
            if values[field] is not None:
                values[field] = (values[field] - 32.0) * 5.0 / 9.0
        normalized_unit = "C"
    elif source_unit == "C":
        normalized_unit = "C"
    else:
        normalized_unit = source_unit
        if unit_inconsistent:
            for field in TEMPERATURE_FIELDS:
                values[field] = None

    source_flags = message.get("quality_flags", [])
    if not isinstance(source_flags, list):
        return None
    flags = list(source_flags)
    if unit_inconsistent:
        flags.append("unit_inconsistent")

    return {
        "device_id": device_id,
        "run_id": run_id,
        "cycle_number": cycle_number,
        "device_type": master_device["device_type"],
        "rack_id": master_device["rack_id"],
        "event_time": event_time,
        "ingestion_time": message.get("ingestion_time"),
        **values,
        "source_unit": source_unit,
        "unit": normalized_unit,
        "counter_reset": False,
        "unit_inconsistent": unit_inconsistent,
        "heartbeat_gap": False,
        "heartbeat_gap_seconds": None,
        "quality_flags": sorted(set(flags)),
    }


def _has_run_identity(message: dict[str, Any]) -> bool:
    run_id = message.get("run_id")
    cycle_number = message.get("cycle_number")
    return (
        isinstance(run_id, str)
        and bool(run_id)
        and isinstance(cycle_number, int)
        and not isinstance(cycle_number, bool)
        and cycle_number >= 0
    )


def _deduplicate_telemetry(frame: pd.DataFrame) -> pd.DataFrame:
    identity_columns = ["device_id", "event_time"]
    if frame["run_id"].notna().all():
        identity_columns.extend(["run_id", "cycle_number"])
    frame = frame.sort_values(
        [*identity_columns, "ingestion_time"],
        na_position="first",
    )
    return frame.drop_duplicates(identity_columns, keep="last").reset_index(drop=True)


def _detect_counter_resets(
    frame: pd.DataFrame,
    run_start_times: set[pd.Timestamp],
) -> pd.DataFrame:
    frame = frame.sort_values(["device_id", "event_time"]).reset_index(drop=True)
    group_columns = ["device_id"]
    if frame["run_id"].notna().all():
        group_columns.append("run_id")
    previous_sequence = (
        frame.groupby(group_columns, sort=False)["sequence"].shift()
    )
    reset = (
        frame["sequence"].notna()
        & previous_sequence.notna()
        & frame["sequence"].lt(previous_sequence)
        & ~frame["event_time"].isin(run_start_times)
    )
    frame["counter_reset"] = reset
    frame.loc[reset, ["sequence", "uptime_s"]] = pd.NA
    if reset.any():
        frame.loc[reset, "quality_flags"] = frame.loc[reset, "quality_flags"].map(
            lambda flags: sorted(set(flags + ["counter_reset"]))
        )
    return frame.reset_index(drop=True)


def _detect_heartbeat_gaps(
    frame: pd.DataFrame,
    reports: list[dict[str, Any]],
    active_devices: dict[str, dict[str, Any]],
    timeout_seconds: float,
) -> tuple[int, list[str]]:
    has_run_identity = frame["run_id"].notna().all()
    missing_by_report: dict[str, set[str]] = {
        report["report_id"]: set() for report in reports
    }
    if has_run_identity:
        observed_counts = frame.groupby(["run_id", "event_time"]).size().to_dict()
        observed_times_by_device = {
            (run_id, device_id): set(device_rows["event_time"])
            for (run_id, device_id), device_rows in frame.groupby(
                ["run_id", "device_id"], sort=False
            )
        }
        row_index_by_device_time = {
            (run_id, device_id, event_time): index
            for index, run_id, device_id, event_time in zip(
                frame.index,
                frame["run_id"],
                frame["device_id"],
                frame["event_time"],
            )
        }
    else:
        observed_counts = frame.groupby("event_time").size().to_dict()
        observed_times_by_device = {
            device_id: set(device_rows["event_time"])
            for device_id, device_rows in frame.groupby("device_id", sort=False)
        }
        row_index_by_device_time = {
            (device_id, event_time): index
            for index, device_id, event_time in zip(
                frame.index,
                frame["device_id"],
                frame["event_time"],
            )
        }
    verified_report_ids: set[str] = set()
    unverified_report_ids: list[str] = []
    for report in reports:
        observed_key = (
            (report["run_id"], report["simulated_at"])
            if has_run_identity
            else report["simulated_at"]
        )
        observed_count = int(observed_counts.get(observed_key, 0))
        if observed_count == report["published_messages"]:
            verified_report_ids.add(report["report_id"])
        else:
            unverified_report_ids.append(report["report_id"])

    for run_id in sorted({report["run_id"] for report in reports}):
        run_reports = [
            report for report in reports if report["run_id"] == run_id
        ]
        for device_id in active_devices:
            observed_key = (
                (run_id, device_id) if has_run_identity else device_id
            )
            observed_times = observed_times_by_device.get(observed_key, set())
            last_seen: pd.Timestamp | None = None
            last_seen_index: int | None = None
            for report_index, report in enumerate(run_reports):
                report_time = report["simulated_at"]
                if report_time not in observed_times:
                    continue
                if last_seen is not None and last_seen_index is not None:
                    gap_seconds = (report_time - last_seen).total_seconds()
                    if gap_seconds > timeout_seconds:
                        for missing_report in run_reports[last_seen_index + 1 : report_index]:
                            if (
                                missing_report["report_id"] in verified_report_ids
                                and missing_report["simulated_at"] not in observed_times
                            ):
                                missing_by_report[missing_report["report_id"]].add(device_id)
                        row_key = (
                            (run_id, device_id, report_time)
                            if has_run_identity
                            else (device_id, report_time)
                        )
                        row_index = row_index_by_device_time.get(row_key)
                        if row_index is not None:
                            frame.at[row_index, "heartbeat_gap"] = True
                            frame.at[row_index, "heartbeat_gap_seconds"] = gap_seconds
                            frame.at[row_index, "quality_flags"] = sorted(
                                set(frame.at[row_index, "quality_flags"] + ["heartbeat_gap"])
                            )
                last_seen = report_time
                last_seen_index = report_index

    captured = sum(
        min(
            len(missing_by_report[report["report_id"]]),
            report["injected"]["heartbeat_missing"],
        )
        for report in reports
        if report["report_id"] in verified_report_ids
    )
    return captured, unverified_report_ids
