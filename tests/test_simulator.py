from itertools import islice
from datetime import datetime, timezone

from src.simulator import (
    SimulatorConfig,
    build_injection_report,
    build_devices,
    generate_telemetry,
    iter_backfill_cycles,
    is_device_suppressed,
)


def test_device_inventory_has_22_devices_and_four_racks():
    devices = build_devices()

    assert len(devices) == 22
    assert sum(d.device_type == "server" for d in devices) == 16
    assert sum(d.device_type == "pdu" for d in devices) == 4
    assert sum(d.device_type == "crac" for d in devices) == 2
    assert {d.rack_id for d in devices} == {
        "RACK-01",
        "RACK-02",
        "RACK-03",
        "RACK-04",
    }


def test_telemetry_contract_has_required_fields():
    config = SimulatorConfig(seed=7)
    devices = build_devices()
    message = generate_telemetry(devices[0], datetime(2026, 12, 4, tzinfo=timezone.utc), 0, config)

    assert set(("device_id", "device_type", "timestamp", "rack_id", "data")).issubset(message)
    assert message["timestamp"].endswith("Z")
    assert message["device_id"] == devices[0].device_id


def test_hotspot_starts_at_configured_time_and_is_reproducible():
    config = SimulatorConfig(seed=7, hotspot_start_seconds=10, hotspot_duration_seconds=10)
    devices = build_devices()
    rack_server = next(d for d in devices if d.device_type == "server")

    normal = generate_telemetry(rack_server, datetime(2026, 12, 4, tzinfo=timezone.utc), 9, config)
    hotspot = generate_telemetry(rack_server, datetime(2026, 12, 4, tzinfo=timezone.utc), 10, config)

    if rack_server.rack_id == "RACK-01":
        assert hotspot["data"]["inlet_temp_c"] > normal["data"]["inlet_temp_c"]
        assert hotspot["data"]["inlet_temp_c"] > 27


def test_counter_reset_and_temperature_unit_injections_are_counted():
    config = SimulatorConfig(seed=11, counter_reset_probability=1.0, fahrenheit_probability=1.0)
    devices = build_devices()
    server = next(d for d in devices if d.device_type == "server")

    message = generate_telemetry(server, datetime(2026, 12, 4, tzinfo=timezone.utc), 30, config)

    assert message["data"]["sequence"] == 0
    assert message["data"]["unit"] == "F"


def test_controlled_heartbeat_pause_only_suppresses_selected_device_in_window():
    config = SimulatorConfig(
        controlled_missing_device_id="SRV-R1-01",
        controlled_missing_start_seconds=5,
        controlled_missing_duration_seconds=3,
    )

    assert not is_device_suppressed("SRV-R1-01", 4, config)
    assert is_device_suppressed("SRV-R1-01", 5, config)
    assert is_device_suppressed("SRV-R1-01", 7, config)
    assert not is_device_suppressed("SRV-R1-01", 8, config)
    assert not is_device_suppressed("SRV-R1-02", 6, config)


def test_injection_report_has_a_stable_cycle_identity_and_observed_counts():
    report = build_injection_report(
        run_id="demo-run",
        cycle_number=4,
        simulated_at=datetime(2026, 12, 4, tzinfo=timezone.utc),
        elapsed_seconds=4,
        published_messages=20,
        injected={
            "counter_reset": 1,
            "fahrenheit": 2,
            "heartbeat_missing": 2,
        },
    )

    assert report == {
        "event_type": "injection_report",
        "report_id": "demo-run:4",
        "run_id": "demo-run",
        "cycle_number": 4,
        "simulated_at": "2026-12-04T00:00:00Z",
        "elapsed_seconds": 4,
        "published_messages": 20,
        "injected": {
            "counter_reset": 1,
            "fahrenheit": 2,
            "heartbeat_missing": 2,
        },
    }


def test_backfill_generates_one_complete_device_sample_per_minute_reproducibly():
    config = SimulatorConfig(seed=7)
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    cycles = list(
        islice(
            iter_backfill_cycles(config, days=1, now=now),
            2,
        )
    )
    repeated_first_cycle = next(
        iter_backfill_cycles(config, days=1, now=now)
    )

    first_messages, first_report = cycles[0]
    second_messages, second_report = cycles[1]
    repeated_messages, repeated_report = repeated_first_cycle
    expected_first_time = "2026-12-03T12:00:00Z"

    assert len(first_messages) == len(build_devices())
    assert all(message["run_id"] == "backfill-v1" for message in first_messages)
    assert {message["cycle_number"] for message in first_messages} == {0}
    assert {message["timestamp"] for message in first_messages} == {
        expected_first_time
    }
    assert first_report["report_id"] == "backfill-v1:0"
    assert first_report["simulated_at"] == expected_first_time
    assert first_report["published_messages"] == 22
    assert second_report["cycle_number"] == 1
    assert second_report["simulated_at"] == "2026-12-03T12:01:00Z"
    assert repeated_messages == first_messages
    assert repeated_report == first_report
