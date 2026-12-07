from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from kafka.structs import OffsetAndMetadata, TopicPartition

from src.raw_storage import (
    MongoInjectionReportStore,
    MongoRawTelemetryStore,
    consume_raw_messages,
    read_injection_reports,
)


def telemetry_message():
    return {
        "device_id": "SRV-R1-01",
        "device_type": "server",
        "timestamp": "2026-12-04T00:00:00Z",
        "rack_id": "RACK-01",
        "data": {"cpu_pct": 40.0},
        "ingestion_time": "2026-12-04T00:00:01Z",
        "quality_flags": [],
    }


def test_mongo_store_persists_the_full_message_and_ingestion_time():
    collection = Mock()
    message = telemetry_message()

    MongoRawTelemetryStore(collection).save(message)

    collection.insert_one.assert_called_once()
    stored_message = collection.insert_one.call_args.args[0]
    assert stored_message == message
    assert stored_message is not message
    assert stored_message["ingestion_time"] == "2026-12-04T00:00:01Z"


@pytest.mark.parametrize(
    ("message", "error"),
    [
        (None, TypeError),
        ({"device_id": "SRV-R1-01"}, ValueError),
        ({**telemetry_message(), "ingestion_time": "not-a-time"}, ValueError),
        ({**telemetry_message(), "ingestion_time": "2026-12-04T00:00:01"}, ValueError),
        ({**telemetry_message(), "ingestion_time": "2026-12-04T07:00:01+07:00"}, ValueError),
    ],
)
def test_mongo_store_rejects_messages_without_utc_ingestion_time(message, error):
    collection = Mock()

    with pytest.raises(error):
        MongoRawTelemetryStore(collection).save(message)

    collection.insert_one.assert_not_called()


def test_kafka_offset_is_committed_only_after_mongo_write():
    events = []
    message = telemetry_message()
    consumer = Mock()
    record = SimpleNamespace(
        value=message,
        topic="datacenter.telemetry",
        partition=0,
        offset=8,
    )
    consumer.__iter__ = Mock(return_value=iter([record]))
    store = Mock()
    store.save.side_effect = lambda value: events.append(("save", value))
    consumer.commit.side_effect = lambda offsets: events.append(("commit", offsets))

    consume_raw_messages(consumer, store)

    assert events == [
        ("save", message),
        (
            "commit",
            {TopicPartition("datacenter.telemetry", 0): OffsetAndMetadata(9, None, -1)},
        ),
    ]


def test_kafka_offset_is_not_committed_when_mongo_write_fails():
    consumer = Mock()
    consumer.__iter__ = Mock(
        return_value=iter(
            [
                SimpleNamespace(
                    value=telemetry_message(),
                    topic="datacenter.telemetry",
                    partition=0,
                    offset=8,
                )
            ]
        )
    )
    store = Mock()
    store.save.side_effect = RuntimeError("MongoDB unavailable")

    with pytest.raises(RuntimeError, match="MongoDB unavailable"):
        consume_raw_messages(consumer, store)

    consumer.commit.assert_not_called()


def injection_report():
    return {
        "event_type": "injection_report",
        "report_id": "run-1:0",
        "run_id": "run-1",
        "cycle_number": 0,
        "simulated_at": "2026-12-06T12:00:00Z",
        "elapsed_seconds": 0,
        "published_messages": 22,
        "injected": {
            "counter_reset": 0,
            "fahrenheit": 2,
            "heartbeat_missing": 1,
        },
        "ingestion_time": "2026-12-06T12:00:01Z",
    }


def test_injection_reports_are_persisted_idempotently_by_report_id():
    collection = Mock()
    report = injection_report()

    MongoInjectionReportStore(collection).save(report)

    collection.replace_one.assert_called_once_with(
        {"report_id": "run-1:0"},
        report,
        upsert=True,
    )


def test_kafka_injection_report_is_sent_to_its_own_mongo_collection():
    consumer = Mock()
    record = SimpleNamespace(
        value=injection_report(),
        topic="datacenter.injection_report",
        partition=1,
        offset=12,
    )
    consumer.__iter__ = Mock(return_value=iter([record]))
    telemetry_store = Mock()
    report_store = Mock()

    consume_raw_messages(consumer, telemetry_store, report_store)

    telemetry_store.save.assert_not_called()
    report_store.save.assert_called_once_with(record.value)
    consumer.commit.assert_called_once_with(
        {
            TopicPartition("datacenter.injection_report", 1): OffsetAndMetadata(
                13,
                None,
                -1,
            )
        }
    )


def test_etl_can_read_injection_reports_for_one_simulator_run():
    collection = Mock()
    rows = [injection_report()]
    collection.find.return_value.sort.return_value = rows

    result = read_injection_reports(collection, run_id="run-1")

    assert result == rows
    collection.find.assert_called_once_with({"run_id": "run-1"}, {"_id": 0})


def test_injection_report_store_rejects_missing_injection_counts():
    collection = Mock()
    report = injection_report()
    del report["injected"]["heartbeat_missing"]

    with pytest.raises(ValueError, match="heartbeat_missing"):
        MongoInjectionReportStore(collection).save(report)

    collection.replace_one.assert_not_called()


def test_injection_report_store_rejects_missing_simulated_timestamp():
    collection = Mock()
    report = injection_report()
    del report["simulated_at"]

    with pytest.raises(ValueError, match="simulated_at"):
        MongoInjectionReportStore(collection).save(report)

    collection.replace_one.assert_not_called()
