from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Iterable

import paho.mqtt.client as mqtt
from kafka import KafkaProducer


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def quality_flags(payload: dict) -> list[str]:
    flags: list[str] = []
    required = {
        "device_type": "missing_device_type",
        "rack_id": "missing_rack_id",
        "data": "missing_data",
        "timestamp": "missing_timestamp",
        "device_id": "missing_device_id",
    }
    for field, flag in required.items():
        if field not in payload or payload[field] is None:
            flags.append(flag)
    if "timestamp" in payload:
        timestamp = payload["timestamp"]
        if not isinstance(timestamp, str) or not timestamp.endswith("Z"):
            flags.append("invalid_timestamp")
    if "data" in payload and not isinstance(payload["data"], dict):
        flags.append("invalid_data")
    return flags


def enrich_for_kafka(payload: dict, ingestion_time: str | None = None) -> dict:
    enriched = dict(payload)
    enriched["ingestion_time"] = ingestion_time or utc_now()
    enriched["quality_flags"] = quality_flags(payload)
    return enriched


def enrich_injection_report(
    report: dict,
    ingestion_time: str | None = None,
) -> dict:
    if report.get("event_type") != "injection_report":
        raise ValueError("MQTT injection report must have event_type injection_report")
    enriched = dict(report)
    enriched["ingestion_time"] = ingestion_time or utc_now()
    return enriched


class MqttKafkaBridge:
    def __init__(
        self,
        mqtt_host: str,
        mqtt_port: int,
        mqtt_topic: str,
        kafka_bootstrap: str,
        kafka_topic: str,
        mqtt_injection_topic: str = "pid/datacenter/injection-report",
        kafka_injection_topic: str = "datacenter.injection_report",
    ) -> None:
        self.mqtt_host = mqtt_host
        self.mqtt_port = mqtt_port
        self.mqtt_topic = mqtt_topic
        self.kafka_topic = kafka_topic
        self.mqtt_injection_topic = mqtt_injection_topic
        self.kafka_injection_topic = kafka_injection_topic
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap,
            value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
            key_serializer=lambda value: value.encode("utf-8") if value else None,
            acks="all",
            retries=3,
        )
        self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_message = self.on_message

    def on_connect(self, client, userdata, flags, reason_code, properties):
        client.subscribe(
            [
                (self.mqtt_topic, 1),
                (self.mqtt_injection_topic, 1),
            ]
        )

    def on_message(self, client, userdata, message):
        is_injection_report = message.topic == self.mqtt_injection_topic
        try:
            payload = json.loads(message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            if is_injection_report:
                raise ValueError("MQTT injection report is not valid JSON")
            payload = {
                "timestamp": utc_now(),
                "data": {},
                "quality_flags": ["invalid_json"],
                "ingestion_time": utc_now(),
            }

        if not isinstance(payload, dict):
            raise ValueError("MQTT message must be a JSON object")
        if is_injection_report:
            enriched = enrich_injection_report(payload)
            kafka_topic = self.kafka_injection_topic
        elif message.topic == self.mqtt_topic:
            enriched = enrich_for_kafka(payload)
            if "quality_flags" in payload and isinstance(payload["quality_flags"], list):
                enriched["quality_flags"] = sorted(set(enriched["quality_flags"] + payload["quality_flags"]))
            kafka_topic = self.kafka_topic
        else:
            raise ValueError(f"Received message for unsubscribed MQTT topic {message.topic!r}")
        key = enriched.get("device_id")
        if is_injection_report:
            key = enriched.get("run_id")
        self.producer.send(
            kafka_topic,
            key=str(key) if key else None,
            value=enriched,
        )
        self.producer.flush(timeout=10)

    def run(self) -> None:
        running = True

        def stop(_signum, _frame):
            nonlocal running
            running = False

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)
        self.mqtt_client.connect(self.mqtt_host, self.mqtt_port)
        self.mqtt_client.loop_start()
        print(
            json.dumps(
                {
                    "event": "bridge_started",
                    "mqtt_topic": self.mqtt_topic,
                    "kafka_topic": self.kafka_topic,
                }
            )
        )
        while running:
            time.sleep(0.25)
        self.mqtt_client.loop_stop()
        self.mqtt_client.disconnect()
        self.producer.close()


def main(argv: Iterable[str] | None = None) -> int:
    import os

    parser = argparse.ArgumentParser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    bridge = MqttKafkaBridge(
        mqtt_host=os.getenv("MQTT_HOST", "localhost"),
        mqtt_port=int(os.getenv("MQTT_PORT", "1883")),
        mqtt_topic=os.getenv("MQTT_TOPIC", "pid/datacenter/telemetry"),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        kafka_topic=os.getenv("KAFKA_RAW_TOPIC", "datacenter.telemetry"),
        mqtt_injection_topic=os.getenv(
            "MQTT_INJECTION_REPORT_TOPIC",
            "pid/datacenter/injection-report",
        ),
        kafka_injection_topic=os.getenv(
            "KAFKA_INJECTION_REPORT_TOPIC",
            "datacenter.injection_report",
        ),
    )
    bridge.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
