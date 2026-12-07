from datetime import datetime, timezone
from unittest.mock import Mock

import pandas as pd
import pytest

from src.etl import (
    process_telemetry_batch,
    read_quality_report,
    run_etl_job,
    write_warehouse_staging,
)


def telemetry(timestamp, sequence, unit="C", inlet_temp=20.0, outlet_temp=30.0):
    return {
        "device_id": "SRV-R1-01",
        "device_type": "server",
        "timestamp": timestamp,
        "rack_id": "RACK-01",
        "data": {
            "sequence": sequence,
            "uptime_s": sequence,
            "unit": unit,
            "inlet_temp_c": inlet_temp,
            "outlet_temp_c": outlet_temp,
        },
    }


def injection_report(
    timestamp,
    cycle,
    counter_reset=0,
    fahrenheit=0,
    heartbeat_missing=0,
    published_messages=None,
):
    return {
        "event_type": "injection_report",
        "report_id": f"run-1:{cycle}",
        "run_id": "run-1",
        "cycle_number": cycle,
        "simulated_at": timestamp,
        "elapsed_seconds": cycle * 60,
        "published_messages": (
            max(0, 1 - heartbeat_missing)
            if published_messages is None
            else published_messages
        ),
        "injected": {
            "counter_reset": counter_reset,
            "fahrenheit": fahrenheit,
            "heartbeat_missing": heartbeat_missing,
        },
    }


def master_data():
    return {
        "devices": [
            {
                "device_id": "SRV-R1-01",
                "device_type": "server",
                "rack_id": "RACK-01",
                "is_active": True,
            }
        ],
        "racks": [{"rack_id": "RACK-01", "location": "Rack 01"}],
        "thresholds": [
            {
                "threshold_key": "heartbeat_timeout",
                "threshold_value": 120,
                "unit": "seconds",
            }
        ],
    }


def test_etl_detects_counter_reset_and_normalizes_fahrenheit_without_changing_raw_fields():
    start = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    timestamps = [
        "2026-12-06T12:00:00Z",
        "2026-12-06T12:01:00Z",
        "2026-12-06T12:02:00Z",
    ]
    records = [
        telemetry(timestamps[0], 0),
        telemetry(timestamps[1], 60),
        telemetry(timestamps[2], 0, "F", 68.0, 86.0),
    ]
    reports = [
        injection_report(timestamps[0], 0),
        injection_report(timestamps[1], 1),
        injection_report(timestamps[2], 2, counter_reset=1, fahrenheit=1),
    ]

    result = process_telemetry_batch(
        records,
        reports,
        master_data(),
        start,
        datetime(2026, 12, 6, 12, 3, tzinfo=timezone.utc),
    )

    reset_row = result.records.iloc[-1]
    assert bool(reset_row["counter_reset"])
    assert pd.isna(reset_row["sequence"])
    assert pd.isna(reset_row["uptime_s"])
    assert reset_row["source_unit"] == "F"
    assert bool(reset_row["unit_inconsistent"])
    assert reset_row["inlet_temp_c"] == 20.0
    assert reset_row["outlet_temp_c"] == 30.0
    assert result.quality_report["injections"]["counter_reset"] == {
        "inserted": 1,
        "captured": 1,
    }
    assert result.quality_report["injections"]["unit_inconsistent"] == {
        "inserted": 1,
        "captured": 1,
    }
    assert records[-1]["data"]["inlet_temp_c"] == 68.0
    warehouse_connection = RecordingWarehouseConnection()
    write_warehouse_staging(warehouse_connection, result.records)
    persisted_reset = warehouse_connection.cursor_instance.batch_executed[0][1][-1]
    assert persisted_reset[11:13] == (None, None)


def test_warehouse_staging_writes_and_commits_rows_in_bounded_batches():
    rows = [
        {
            "device_id": f"SRV-R1-{index:04}",
            "device_type": "server",
            "rack_id": "RACK-01",
            "event_time": datetime(2026, 12, 6, 12, 0, index % 60, tzinfo=timezone.utc),
            "ingestion_time": datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
            "cpu_pct": 50.0,
            "mem_pct": 60.0,
            "inlet_temp_c": 20.0,
            "outlet_temp_c": 30.0,
            "supply_temp_c": 18.0,
            "fan_rpm": 1200.0,
            "sequence": index,
            "uptime_s": index,
            "power_kw": 1.5,
            "current_a": 2.0,
            "source_unit": "C",
            "unit": "C",
            "counter_reset": False,
            "unit_inconsistent": False,
            "heartbeat_gap": False,
            "heartbeat_gap_seconds": None,
            "quality_flags": [],
            "run_id": "run-1",
            "cycle_number": index,
        }
        for index in range(1001)
    ]
    connection = RecordingWarehouseConnection()

    write_warehouse_staging(connection, pd.DataFrame(rows))

    batches = connection.cursor_instance.batch_executed
    assert [len(parameters) for _, parameters in batches] == [1000, 1]
    assert connection.commit_count == 2
    assert sum(len(parameters) for _, parameters in batches) == len(rows)


def test_etl_detects_missing_heartbeats_from_active_devices_and_reported_simulation_ticks():
    start = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    timestamps = [f"2026-12-06T12:0{minute}:00Z" for minute in range(4)]
    devices = [
        {
            "device_id": device_id,
            "device_type": "server",
            "rack_id": "RACK-01",
            "is_active": True,
        }
        for device_id in ("SRV-R1-01", "SRV-R1-02")
    ]
    records = [
        telemetry(timestamps[0], 0),
        {
            **telemetry(timestamps[0], 0),
            "device_id": "SRV-R1-02",
        },
        telemetry(timestamps[1], 60),
        telemetry(timestamps[2], 120),
        telemetry(timestamps[3], 180),
        {
            **telemetry(timestamps[3], 180),
            "device_id": "SRV-R1-02",
        },
    ]
    reports = [
        injection_report(timestamps[0], 0, published_messages=2),
        injection_report(
            timestamps[1],
            1,
            heartbeat_missing=1,
            published_messages=1,
        ),
        injection_report(
            timestamps[2],
            2,
            heartbeat_missing=1,
            published_messages=1,
        ),
        injection_report(timestamps[3], 3, published_messages=2),
    ]

    result = process_telemetry_batch(
        records,
        reports,
        {
            **master_data(),
            "devices": devices,
        },
        start,
        datetime(2026, 12, 6, 12, 4, tzinfo=timezone.utc),
    )

    resumed_device = result.records[
        result.records["device_id"] == "SRV-R1-02"
    ].iloc[-1]
    assert bool(resumed_device["heartbeat_gap"])
    assert resumed_device["heartbeat_gap_seconds"] == 180
    assert result.quality_report["injections"]["heartbeat_missing"] == {
        "inserted": 2,
        "captured": 2,
    }
    assert result.quality_report["heartbeat_unverified_report_ids"] == []


def test_etl_does_not_capture_a_single_miss_below_the_master_heartbeat_timeout():
    start = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    timestamps = [
        "2026-12-06T12:00:00Z",
        "2026-12-06T12:01:00Z",
        "2026-12-06T12:02:00Z",
    ]
    result = process_telemetry_batch(
        [telemetry(timestamps[0], 0), telemetry(timestamps[2], 120)],
        [
            injection_report(timestamps[0], 0),
            injection_report(timestamps[1], 1, heartbeat_missing=1),
            injection_report(timestamps[2], 2),
        ],
        master_data(),
        start,
        datetime(2026, 12, 6, 12, 3, tzinfo=timezone.utc),
    )

    assert not bool(result.records.iloc[-1]["heartbeat_gap"])
    assert result.quality_report["injections"]["heartbeat_missing"] == {
        "inserted": 1,
        "captured": 0,
    }


def test_etl_does_not_claim_heartbeat_injection_when_storage_count_disagrees():
    timestamps = [f"2026-12-06T12:0{minute}:00Z" for minute in range(4)]
    reports = [
        injection_report(timestamp, cycle, published_messages=1)
        for cycle, timestamp in enumerate(timestamps)
    ]
    result = process_telemetry_batch(
        [telemetry(timestamps[0], 0), telemetry(timestamps[3], 180)],
        reports,
        master_data(),
        datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
        datetime(2026, 12, 6, 12, 4, tzinfo=timezone.utc),
    )

    assert result.quality_report["injections"]["heartbeat_missing"] == {
        "inserted": 0,
        "captured": 0,
    }
    assert result.quality_report["heartbeat_unverified_report_ids"] == [
        "run-1:1",
        "run-1:2",
    ]


def test_etl_rejects_overlapping_simulator_runs_without_telemetry_run_ids():
    first_run = [
        injection_report("2026-12-06T12:00:00Z", 0),
        injection_report("2026-12-06T12:02:00Z", 1),
    ]
    second_run = [
        {
            **injection_report("2026-12-06T12:01:00Z", 0),
            "report_id": "run-2:0",
            "run_id": "run-2",
        },
        {
            **injection_report("2026-12-06T12:03:00Z", 1),
            "report_id": "run-2:1",
            "run_id": "run-2",
        },
    ]

    with pytest.raises(ValueError, match="telemetry has no run_id"):
        process_telemetry_batch(
            [telemetry("2026-12-06T12:00:00Z", 0)],
            first_run + second_run,
            master_data(),
            datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
            datetime(2026, 12, 6, 12, 4, tzinfo=timezone.utc),
        )


def test_etl_keeps_overlapping_runs_separate_when_telemetry_has_run_identity():
    timestamps = [
        "2026-12-06T12:00:00Z",
        "2026-12-06T12:01:00Z",
    ]
    records = []
    reports = []
    for run_id in ("run-a", "run-b"):
        for cycle, timestamp in enumerate(timestamps):
            records.append(
                {
                    **telemetry(timestamp, cycle * 60),
                    "run_id": run_id,
                    "cycle_number": cycle,
                }
            )
            reports.append(
                {
                    **injection_report(timestamp, cycle),
                    "report_id": f"{run_id}:{cycle}",
                    "run_id": run_id,
                }
            )

    result = process_telemetry_batch(
        records,
        reports,
        master_data(),
        datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
        datetime(2026, 12, 6, 12, 2, tzinfo=timezone.utc),
    )

    assert result.quality_report["simulator_runs"] == ["run-a", "run-b"]
    assert result.quality_report["telemetry_records_loaded"] == 4
    assert result.quality_report["heartbeat_unverified_report_ids"] == []


def test_etl_ignores_valid_telemetry_outside_the_requested_window():
    timestamp = "2026-12-06T11:59:00Z"
    result = process_telemetry_batch(
        [telemetry(timestamp, 0)],
        [injection_report("2026-12-06T12:00:00Z", 0)],
        master_data(),
        datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
        datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
    )

    assert result.records.empty
    assert result.quality_report["telemetry_records_rejected"] == 0
    assert result.quality_report["telemetry_records_outside_window"] == 1
    assert result.quality_report["heartbeat_unverified_report_ids"] == ["run-1:0"]


def test_etl_requires_injection_reports_instead_of_reporting_zero_insertions():
    with pytest.raises(ValueError, match="no valid simulator injection reports"):
        process_telemetry_batch(
            [],
            [],
            master_data(),
            datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
            datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
        )


def test_etl_rejects_missing_injection_report_cycles():
    with pytest.raises(ValueError, match="missing injection report cycles"):
        process_telemetry_batch(
            [],
            [
                injection_report("2026-12-06T12:00:00Z", 0),
                injection_report("2026-12-06T12:02:00Z", 2),
            ],
            master_data(),
            datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
            datetime(2026, 12, 6, 12, 3, tzinfo=timezone.utc),
        )


def test_etl_does_not_count_a_new_simulator_run_start_as_an_injected_counter_reset():
    first_report = {
        **injection_report("2026-12-06T12:00:00Z", 1),
        "report_id": "run-1:1",
    }
    new_run_report = {
        **injection_report("2026-12-06T12:10:00Z", 0),
        "report_id": "run-2:0",
        "run_id": "run-2",
    }
    result = process_telemetry_batch(
        [
            telemetry("2026-12-06T12:00:00Z", 60),
            telemetry("2026-12-06T12:10:00Z", 0),
        ],
        [first_report, new_run_report],
        master_data(),
        datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
        datetime(2026, 12, 6, 12, 11, tzinfo=timezone.utc),
    )

    assert not bool(result.records.iloc[-1]["counter_reset"])
    assert result.quality_report["injections"]["counter_reset"] == {
        "inserted": 0,
        "captured": 0,
    }


def test_etl_job_reads_sources_and_persists_canonical_rows_and_quality_report(
    monkeypatch,
):
    timestamp = "2026-12-06T12:00:00Z"
    start = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    record = telemetry(timestamp, 0)
    record["ingestion_time"] = "2026-12-06T12:00:01Z"
    record["run_id"] = "run-1"
    record["cycle_number"] = 0
    report = injection_report(timestamp, 0)
    raw_collection = Mock()
    raw_collection.find.return_value = [record]
    injection_collection = Mock()
    injection_collection.find.return_value = [report]
    quality_collection = Mock()
    master_connection = Mock()
    master_connection.cursor.return_value = MasterDataCursor()
    warehouse_connection = RecordingWarehouseConnection()
    star_schema_load = Mock()
    monkeypatch.setattr("src.etl.load_star_schema", star_schema_load)

    result = run_etl_job(
        start,
        datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
        raw_collection,
        injection_collection,
        master_connection,
        warehouse_connection,
        quality_collection,
        job_id="manual-run-1",
    )

    assert result.quality_report["report_id"] == "manual-run-1"
    star_schema_load.assert_called_once_with(
        warehouse_connection,
        result.records,
        master_data(),
        start,
        datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
    )
    raw_collection.find.assert_called_once()
    injection_collection.find.assert_called_once()
    assert warehouse_connection.committed
    stage_insert = next(
        query
        for query, _ in warehouse_connection.cursor_instance.executed
        if "CREATE TABLE" in query
    )
    assert "telemetry_etl_stage" in stage_insert
    assert len(warehouse_connection.cursor_instance.batch_executed) == 1
    saved_row = warehouse_connection.cursor_instance.batch_executed[0][1][0]
    assert saved_row[0:4] == (
        "SRV-R1-01",
        "server",
        "RACK-01",
        datetime(2026, 12, 6, 12, 0),
    )
    assert saved_row[-2:] == ("run-1", 0)
    quality_collection.replace_one.assert_called_once()
    saved_report = quality_collection.replace_one.call_args.args[1]
    assert saved_report["report_id"] == "manual-run-1"
    assert saved_report["injections"]["counter_reset"] == {
        "inserted": 0,
        "captured": 0,
    }
    quality_collection.find_one.return_value = saved_report
    assert read_quality_report(quality_collection, "manual-run-1") == saved_report


class MasterDataCursor:
    def __init__(self):
        self.query = ""

    def execute(self, query, parameters=None):
        self.query = query

    def fetchall(self):
        if "FROM devices" in self.query:
            return master_data()["devices"]
        if "FROM racks" in self.query:
            return master_data()["racks"]
        return master_data()["thresholds"]

    def close(self):
        pass


class RecordingWarehouseCursor:
    def __init__(self):
        self.executed = []
        self.batch_executed = []

    def execute(self, query, parameters=None):
        self.executed.append((query, parameters))

    def executemany(self, query, parameters):
        self.batch_executed.append((query, tuple(parameters)))

    def close(self):
        pass


class RecordingWarehouseConnection:
    def __init__(self):
        self.cursor_instance = RecordingWarehouseCursor()
        self.committed = False
        self.commit_count = 0

    def cursor(self):
        return self.cursor_instance

    def commit(self):
        self.committed = True
        self.commit_count += 1
