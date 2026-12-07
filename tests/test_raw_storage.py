from types import SimpleNamespace
from unittest.mock import Mock

from kafka.structs import OffsetAndMetadata, TopicPartition

from src.raw_storage import (
    MongoInjectionReportStore,
    MongoRawTelemetryStore,
    consume_raw_messages,
)


def injection_report():
    return {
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
        "ingestion_time": "2026-12-04T00:00:01Z",
    }


def test_injection_report_is_saved_to_its_collection_before_kafka_offset_commit():
    events = []
    report = injection_report()
    consumer = Mock()
    record = SimpleNamespace(
        value=report,
        topic="datacenter.injection_report",
        partition=0,
        offset=8,
    )
    consumer.__iter__ = Mock(return_value=iter([record]))
    telemetry_store = Mock()
    report_collection = Mock()
    report_collection.replace_one.side_effect = lambda *args, **kwargs: events.append(
        ("save", args, kwargs)
    )
    report_store = MongoInjectionReportStore(report_collection)
    consumer.commit.side_effect = lambda offsets: events.append(
        ("commit", offsets)
    )

    consume_raw_messages(
        consumer,
        telemetry_store,
        report_store,
    )

    assert events[0] == (
        "save",
        ({"report_id": "run-1:0"}, report),
        {"upsert": True},
    )
    assert events[1] == (
        "commit",
        {
            TopicPartition("datacenter.injection_report", 0): OffsetAndMetadata(
                9,
                None,
                -1,
            )
        },
    )
    telemetry_store.save.assert_not_called()


def test_backfill_telemetry_is_upserted_by_run_cycle_and_device():
    collection = Mock()
    message = {
        "device_id": "SRV-R1-01",
        "timestamp": "2026-12-04T00:00:00Z",
        "run_id": "backfill-v1",
        "cycle_number": 0,
        "ingestion_time": "2026-12-04T00:00:01Z",
    }

    MongoRawTelemetryStore(collection).save(message)

    collection.replace_one.assert_called_once_with(
        {
            "run_id": "backfill-v1",
            "cycle_number": 0,
            "device_id": "SRV-R1-01",
        },
        message,
        upsert=True,
    )
