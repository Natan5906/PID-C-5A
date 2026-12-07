import json
from types import SimpleNamespace
from unittest.mock import patch

from src.bridge import enrich_for_kafka
from src.bridge import MqttKafkaBridge


def test_bridge_preserves_payload_and_adds_ingestion_contract():
    payload = {
        "device_id": "SRV-R1-01",
        "device_type": "server",
        "timestamp": "2026-12-04T00:00:00Z",
        "rack_id": "RACK-01",
        "data": {"cpu_pct": 40.0},
    }

    enriched = enrich_for_kafka(payload, "2026-12-04T00:00:01Z")

    assert enriched["device_id"] == payload["device_id"]
    assert enriched["data"] == payload["data"]
    assert enriched["ingestion_time"] == "2026-12-04T00:00:01Z"
    assert enriched["quality_flags"] == []


def test_bridge_flags_missing_required_contract_fields():
    invalid_payload = {"device_id": "SRV-R1-01", "timestamp": "2026-12-04T00:00:00Z"}

    enriched = enrich_for_kafka(invalid_payload, "2026-12-04T00:00:01Z")

    assert "missing_device_type" in enriched["quality_flags"]
    assert "missing_rack_id" in enriched["quality_flags"]
    assert "missing_data" in enriched["quality_flags"]


def test_bridge_routes_injection_reports_to_their_own_kafka_topic():
    report = {
        "event_type": "injection_report",
        "report_id": "run-1:0",
        "run_id": "run-1",
        "cycle_number": 0,
        "simulated_at": "2026-12-04T00:00:00Z",
        "elapsed_seconds": 0,
        "published_messages": 22,
        "injected": {
            "counter_reset": 0,
            "fahrenheit": 0,
            "heartbeat_missing": 0,
        },
    }

    with (
        patch("src.bridge.KafkaProducer") as producer_factory,
        patch("src.bridge.mqtt.Client"),
        patch("src.bridge.utc_now", return_value="2026-12-04T00:00:01Z"),
    ):
        bridge = MqttKafkaBridge(
            mqtt_host="mqtt",
            mqtt_port=1883,
            mqtt_topic="pid/datacenter/telemetry",
            kafka_bootstrap="kafka:29092",
            kafka_topic="datacenter.telemetry",
            mqtt_injection_topic="pid/datacenter/injection-report",
            kafka_injection_topic="datacenter.injection_report",
        )
        bridge.on_message(
            None,
            None,
            SimpleNamespace(
                topic="pid/datacenter/injection-report",
                payload=json.dumps(report).encode("utf-8"),
            ),
        )

    producer_factory.return_value.send.assert_called_once_with(
        "datacenter.injection_report",
        key="run-1",
        value={
            **report,
            "ingestion_time": "2026-12-04T00:00:01Z",
        },
    )
