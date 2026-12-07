from __future__ import annotations

import argparse
import json
import math
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Iterator

import paho.mqtt.client as mqtt
import yaml


@dataclass(frozen=True)
class Device:
    device_id: str
    device_type: str
    rack_id: str


@dataclass
class SimulatorConfig:
    seed: int = 2026
    publish_interval_seconds: float = 1.0
    hotspot_start_seconds: int = 600
    hotspot_duration_seconds: int = 600
    counter_reset_probability: float = 0.01
    fahrenheit_probability: float = 0.02
    heartbeat_miss_probability: float = 0.01
    controlled_missing_device_id: str | None = None
    controlled_missing_start_seconds: int = 0
    controlled_missing_duration_seconds: int = 0
    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_topic: str = "pid/datacenter/telemetry"
    mqtt_injection_topic: str = "pid/datacenter/injection-report"


def build_devices() -> list[Device]:
    devices: list[Device] = []
    for rack_number in range(1, 5):
        rack_id = f"RACK-{rack_number:02d}"
        for server_number in range(1, 5):
            devices.append(
                Device(
                    device_id=f"SRV-R{rack_number}-{server_number:02d}",
                    device_type="server",
                    rack_id=rack_id,
                )
            )
        devices.append(
            Device(
                device_id=f"PDU-R{rack_number}",
                device_type="pdu",
                rack_id=rack_id,
            )
        )

    devices.append(Device("CRAC-RACK-01", "crac", "RACK-01"))
    devices.append(Device("CRAC-RACK-04", "crac", "RACK-04"))
    return devices


def is_device_suppressed(
    device_id: str, elapsed_seconds: int, config: SimulatorConfig
) -> bool:
    start = config.controlled_missing_start_seconds
    end = start + config.controlled_missing_duration_seconds
    return (
        device_id == config.controlled_missing_device_id
        and config.controlled_missing_duration_seconds > 0
        and start <= elapsed_seconds < end
    )


def format_timestamp(timestamp: datetime) -> str:
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def build_injection_report(
    run_id: str,
    cycle_number: int,
    simulated_at: datetime,
    elapsed_seconds: int,
    published_messages: int,
    injected: dict[str, int],
) -> dict:
    return {
        "event_type": "injection_report",
        "report_id": f"{run_id}:{cycle_number}",
        "run_id": run_id,
        "cycle_number": cycle_number,
        "simulated_at": format_timestamp(simulated_at),
        "elapsed_seconds": elapsed_seconds,
        "published_messages": published_messages,
        "injected": dict(injected),
    }


def iter_backfill_cycles(
    config: SimulatorConfig,
    days: int = 7,
    now: datetime | None = None,
) -> Iterator[tuple[list[dict], dict]]:
    if days <= 0 or days > 7:
        raise ValueError("Backfill window must be between one and seven days")
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("Backfill timestamp must include a timezone")
    current_minute = current_time.astimezone(timezone.utc).replace(
        second=0, microsecond=0
    )
    cycle_count = days * 24 * 60
    last_sample = current_minute - timedelta(minutes=1)
    first_sample = last_sample - timedelta(minutes=cycle_count - 1)
    run_id = "backfill-v1"
    devices = build_devices()

    for cycle_number in range(cycle_count):
        simulated_at = first_sample + timedelta(minutes=cycle_number)
        elapsed_seconds = cycle_number * 60
        rng = random.Random(f"{config.seed}:backfill:{cycle_number}")
        injected = {
            "counter_reset": 0,
            "fahrenheit": 0,
            "heartbeat_missing": 0,
        }
        messages = []
        for device in devices:
            if is_device_suppressed(device.device_id, elapsed_seconds, config):
                injected["heartbeat_missing"] += 1
                continue
            if rng.random() < config.heartbeat_miss_probability:
                injected["heartbeat_missing"] += 1
                continue
            message = generate_telemetry(
                device,
                simulated_at,
                elapsed_seconds,
                config,
            )
            sequence = message["data"].get("sequence")
            if device.device_type == "server" and elapsed_seconds and sequence == 0:
                injected["counter_reset"] += 1
            if message["data"].get("unit") == "F":
                injected["fahrenheit"] += 1
            messages.append(
                {
                    **message,
                    "run_id": run_id,
                    "cycle_number": cycle_number,
                }
            )
        report = build_injection_report(
            run_id=run_id,
            cycle_number=cycle_number,
            simulated_at=simulated_at,
            elapsed_seconds=elapsed_seconds,
            published_messages=len(messages),
            injected=injected,
        )
        yield messages, report


def _celsius_to_fahrenheit(value: float) -> float:
    return value * 9.0 / 5.0 + 32.0


def generate_telemetry(
    device: Device,
    timestamp: datetime,
    elapsed_seconds: int,
    config: SimulatorConfig,
) -> dict:
    rng = random.Random(f"{config.seed}:{device.device_id}:{elapsed_seconds}")
    hour = timestamp.hour
    load_profile = 0.35 + 0.25 * math.sin((elapsed_seconds % 86400) / 86400 * 2 * math.pi - math.pi / 2)
    workday_ramp = 0.15 if 8 <= hour <= 18 else 0.0
    hotspot_active = (
        config.hotspot_start_seconds
        <= elapsed_seconds
        < config.hotspot_start_seconds + config.hotspot_duration_seconds
    )

    if device.device_type == "server":
        rack_number = int(device.rack_id.split("-")[1])
        cpu_pct = min(100.0, 35.0 + 40.0 * load_profile + workday_ramp * 100 + rng.uniform(-4, 4))
        mem_pct = min(100.0, 45.0 + cpu_pct * 0.25 + rng.uniform(-3, 3))
        inlet_c = 21.0 + rng.uniform(-0.8, 0.8) + workday_ramp
        if hotspot_active and rack_number == 1:
            inlet_c += 7.0
        outlet_c = inlet_c + 9.0 + cpu_pct * 0.04 + rng.uniform(-0.5, 0.5)
        fan_rpm = round(5200 + cpu_pct * 31 + rng.uniform(-200, 200), 1)
        sequence = elapsed_seconds

        if rng.random() < config.counter_reset_probability:
            sequence = 0

        unit = "F" if rng.random() < config.fahrenheit_probability else "C"
        inlet_value = _celsius_to_fahrenheit(inlet_c) if unit == "F" else inlet_c
        outlet_value = _celsius_to_fahrenheit(outlet_c) if unit == "F" else outlet_c
        data = {
            "cpu_pct": round(cpu_pct, 2),
            "mem_pct": round(mem_pct, 2),
            "inlet_temp_c": round(inlet_value, 2),
            "outlet_temp_c": round(outlet_value, 2),
            "fan_rpm": round(fan_rpm, 1),
            "sequence": sequence,
            "uptime_s": elapsed_seconds if sequence else 0,
            "unit": unit,
        }
    elif device.device_type == "pdu":
        rack_number = int(device.rack_id.split("-")[1])
        base_load = 2.5 + rack_number * 0.15
        power_kw = round(base_load + 1.2 * load_profile + workday_ramp * 2 + rng.uniform(-0.12, 0.12), 3)
        data = {
            "power_kw": power_kw,
            "current_a": round(power_kw * 1000 / (rack_number * 10 + 200), 2),
            "sequence": elapsed_seconds,
            "uptime_s": elapsed_seconds,
            "unit": "C",
        }
    else:
        supply_temp_c = 16.5 + rng.uniform(-0.5, 0.5)
        if hotspot_active and device.rack_id == "RACK-01":
            supply_temp_c += 1.5
        data = {
            "supply_temp_c": round(supply_temp_c, 2),
            "power_kw": round(18.0 + 5.0 * load_profile + workday_ramp * 4 + rng.uniform(-0.8, 0.8), 3),
            "sequence": elapsed_seconds,
            "uptime_s": elapsed_seconds,
            "unit": "C",
        }

    return {
        "device_id": device.device_id,
        "device_type": device.device_type,
        "timestamp": format_timestamp(timestamp),
        "rack_id": device.rack_id,
        "data": data,
    }


def load_config(path: Path | None = None) -> SimulatorConfig:
    values: dict = {}
    if path and path.exists():
        values = yaml.safe_load(path.read_text()) or {}
    values.update(
        {
            key: value
            for key, value in {
                "seed": _env_int("SIMULATOR_SEED"),
                "publish_interval_seconds": _env_float("SIMULATOR_INTERVAL_SECONDS"),
                "hotspot_start_seconds": _env_int("HOTSPOT_START_SECONDS"),
                "hotspot_duration_seconds": _env_int("HOTSPOT_DURATION_SECONDS"),
                "counter_reset_probability": _env_float("COUNTER_RESET_PROBABILITY"),
                "fahrenheit_probability": _env_float("FAHRENHEIT_PROBABILITY"),
                "heartbeat_miss_probability": _env_float("HEARTBEAT_MISS_PROBABILITY"),
                "controlled_missing_device_id": _env_str(
                    "SIMULATOR_SILENCE_DEVICE_ID"
                ),
                "controlled_missing_start_seconds": _env_int(
                    "SIMULATOR_SILENCE_START_SECONDS"
                ),
                "controlled_missing_duration_seconds": _env_int(
                    "SIMULATOR_SILENCE_DURATION_SECONDS"
                ),
                "mqtt_host": _env_str("MQTT_HOST"),
                "mqtt_port": _env_int("MQTT_PORT"),
                "mqtt_topic": _env_str("MQTT_TOPIC"),
                "mqtt_injection_topic": _env_str(
                    "MQTT_INJECTION_REPORT_TOPIC"
                ),
            }.items()
            if value is not None
        }
    )
    return SimulatorConfig(**values)


def _env_int(name: str) -> int | None:
    value = __import__("os").environ.get(name)
    return int(value) if value is not None else None


def _env_float(name: str) -> float | None:
    value = __import__("os").environ.get(name)
    return float(value) if value is not None else None


def _env_str(name: str) -> str | None:
    return __import__("os").environ.get(name)


def run_simulator(config: SimulatorConfig) -> None:
    devices = build_devices()
    rng = random.Random(config.seed)
    run_id = os.getenv("SIMULATOR_RUN_ID") or uuid.uuid4().hex
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(config.mqtt_host, config.mqtt_port)
    client.loop_start()
    elapsed_seconds = 0
    running = True

    def stop(_signum, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    print(
        json.dumps(
            {
                "event": "simulator_started",
                "device_count": len(devices),
                "mqtt_topic": config.mqtt_topic,
                "interval_seconds": config.publish_interval_seconds,
            }
        )
    )

    while running:
        now = datetime.now(timezone.utc)
        injected = {
            "counter_reset": 0,
            "fahrenheit": 0,
            "heartbeat_missing": 0,
            "controlled_heartbeat_missing": 0,
        }
        published_messages = 0
        for device in devices:
            if is_device_suppressed(
                device.device_id, elapsed_seconds, config
            ):
                injected["heartbeat_missing"] += 1
                injected["controlled_heartbeat_missing"] += 1
                continue
            if rng.random() < config.heartbeat_miss_probability:
                injected["heartbeat_missing"] += 1
                continue
            message = generate_telemetry(device, now, elapsed_seconds, config)
            if (
                device.device_type == "server"
                and elapsed_seconds > 0
                and message["data"].get("sequence") == 0
            ):
                injected["counter_reset"] += 1
            if message["data"].get("unit") == "F":
                injected["fahrenheit"] += 1
            message["run_id"] = run_id
            message["cycle_number"] = elapsed_seconds
            result = client.publish(
                config.mqtt_topic,
                json.dumps(message, separators=(",", ":")),
                qos=1,
            )
            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"MQTT publish failed for {device.device_id}")
            published_messages += 1
        injection_counts = {
            key: value
            for key, value in injected.items()
            if key != "controlled_heartbeat_missing"
        }
        report = build_injection_report(
            run_id=run_id,
            cycle_number=elapsed_seconds,
            simulated_at=now,
            elapsed_seconds=elapsed_seconds,
            published_messages=published_messages,
            injected=injection_counts,
        )
        report_result = client.publish(
            config.mqtt_injection_topic,
            json.dumps(report, separators=(",", ":")),
            qos=1,
        )
        if report_result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError("MQTT publish failed for injection report")
        print(json.dumps(report))
        elapsed_seconds += max(1, round(config.publish_interval_seconds))
        time.sleep(config.publish_interval_seconds)

    client.loop_stop()
    client.disconnect()


def run_backfill(config: SimulatorConfig, days: int) -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(config.mqtt_host, config.mqtt_port)
    client.loop_start()
    try:
        for messages, report in iter_backfill_cycles(config, days=days):
            for message in messages:
                result = client.publish(
                    config.mqtt_topic,
                    json.dumps(message, separators=(",", ":")),
                    qos=1,
                )
                if result.rc != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(
                        f"MQTT publish failed for {message['device_id']}"
                    )
            result = client.publish(
                config.mqtt_injection_topic,
                json.dumps(report, separators=(",", ":")),
                qos=1,
            )
            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError("MQTT publish failed for injection report")
            result.wait_for_publish(timeout=30)
            if not result.is_published():
                raise TimeoutError(
                    f"MQTT injection report {report['report_id']} was not acknowledged"
                )
        print(
            json.dumps(
                {
                    "event": "backfill_complete",
                    "days": days,
                    "cycles": days * 24 * 60,
                    "run_id": "backfill-v1",
                }
            )
        )
    finally:
        client.loop_stop()
        client.disconnect()


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path)
    parser.add_argument("--backfill-days", type=int)
    args = parser.parse_args(list(argv) if argv is not None else None)
    config = load_config(args.config)
    if args.backfill_days is None:
        run_simulator(config)
    else:
        run_backfill(config, days=args.backfill_days)
    return 0


if __name__ == "__main__":
    sys.exit(main())
