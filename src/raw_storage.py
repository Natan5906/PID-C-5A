from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Any

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition
from pymongo import ASCENDING, MongoClient
from pymongo.collection import Collection


class MongoRawTelemetryStore:
    def __init__(self, collection: Collection) -> None:
        self.collection = collection

    def save(self, message: object) -> None:
        if not isinstance(message, dict):
            raise TypeError("Kafka telemetry value must be a JSON object")

        _validate_ingestion_time(message)
        run_id = message.get("run_id")
        cycle_number = message.get("cycle_number")
        if run_id is None and cycle_number is None:
            self.collection.insert_one(dict(message))
            return
        if (
            not isinstance(run_id, str)
            or not run_id
            or not isinstance(cycle_number, int)
            or isinstance(cycle_number, bool)
            or cycle_number < 0
            or not isinstance(message.get("device_id"), str)
            or not message["device_id"]
        ):
            raise ValueError(
                "run-scoped telemetry must include run_id, cycle_number, and device_id"
            )
        self.collection.replace_one(
            {
                "run_id": run_id,
                "cycle_number": cycle_number,
                "device_id": message["device_id"],
            },
            dict(message),
            upsert=True,
        )


class MongoInjectionReportStore:
    def __init__(self, collection: Collection) -> None:
        self.collection = collection

    def save(self, report: object) -> None:
        if not isinstance(report, dict) or report.get("event_type") != "injection_report":
            raise TypeError("Kafka injection report must be an injection_report object")

        report_id = report.get("report_id")
        if not isinstance(report_id, str) or not report_id:
            raise ValueError("injection report must include report_id")
        if not isinstance(report.get("run_id"), str) or not report["run_id"]:
            raise ValueError("injection report must include run_id")
        for field in ("cycle_number", "elapsed_seconds", "published_messages"):
            value = report.get(field)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(f"injection report {field} must be a non-negative integer")
        _validate_utc_timestamp(report.get("simulated_at"), "simulated_at")

        counts = report.get("injected")
        required_counts = {"counter_reset", "fahrenheit", "heartbeat_missing"}
        if not isinstance(counts, dict) or set(counts) != required_counts:
            missing = sorted(required_counts - set(counts) if isinstance(counts, dict) else required_counts)
            raise ValueError(f"injection report is missing injection counts: {', '.join(missing)}")
        if any(not isinstance(value, int) or isinstance(value, bool) or value < 0 for value in counts.values()):
            raise ValueError("injection counts must be non-negative integers")

        _validate_ingestion_time(report)
        self.collection.replace_one(
            {"report_id": report_id},
            dict(report),
            upsert=True,
        )


def _validate_ingestion_time(message: dict) -> None:
    _validate_utc_timestamp(message.get("ingestion_time"), "ingestion_time")


def _validate_utc_timestamp(value: object, field: str) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"message must include {field}")

    timestamp = value
    if timestamp.endswith("Z"):
        timestamp = f"{timestamp[:-1]}+00:00"
    try:
        parsed_time = datetime.fromisoformat(timestamp)
    except ValueError as error:
        raise ValueError(f"{field} must be an ISO-8601 timestamp") from error

    if parsed_time.tzinfo is None or parsed_time.utcoffset() != timedelta(0):
        raise ValueError(f"{field} must be timezone-aware UTC")


def consume_raw_messages(
    consumer: KafkaConsumer,
    store: MongoRawTelemetryStore,
    injection_report_store: MongoInjectionReportStore | None = None,
) -> None:
    for record in consumer:
        persist_record(consumer, store, record, injection_report_store)


def persist_record(
    consumer: KafkaConsumer,
    store: MongoRawTelemetryStore,
    record: Any,
    injection_report_store: MongoInjectionReportStore | None = None,
) -> None:
    value = record.value
    if isinstance(value, dict) and value.get("event_type") == "injection_report":
        if injection_report_store is None:
            raise ValueError("injection report collection is not configured")
        injection_report_store.save(value)
    else:
        store.save(value)
    if "leader_epoch" in OffsetAndMetadata._fields:
        leader_epoch = getattr(record, "leader_epoch", -1)
        offset_metadata = OffsetAndMetadata(
            record.offset + 1,
            None,
            -1 if leader_epoch is None else leader_epoch,
        )
    else:
        offset_metadata = OffsetAndMetadata(record.offset + 1, None)
    consumer.commit(
        {
            TopicPartition(record.topic, record.partition): offset_metadata
        }
    )


def _decode_message(value: bytes) -> object:
    return json.loads(value.decode("utf-8"))


def read_injection_reports(
    collection: Collection,
    run_id: str | None = None,
) -> list[dict[str, Any]]:
    query = {"run_id": run_id} if run_id is not None else {}
    return list(
        collection.find(query, {"_id": 0}).sort(
            [("run_id", ASCENDING), ("cycle_number", ASCENDING)]
        )
    )


def main() -> None:
    mongo_client = MongoClient(
        host=os.getenv("MONGO_HOST", "localhost"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.environ["MONGO_INITDB_ROOT_USERNAME"],
        password=os.environ["MONGO_INITDB_ROOT_PASSWORD"],
        authSource=os.getenv("MONGO_AUTH_SOURCE", "admin"),
    )
    consumer: KafkaConsumer | None = None
    try:
        collection = mongo_client[os.getenv("MONGO_DATABASE", "pid_raw")][
            os.getenv("MONGO_COLLECTION", "telemetry_raw")
        ]
        collection.create_index([("ingestion_time", ASCENDING)])
        collection.create_index(
            [
                ("run_id", ASCENDING),
                ("cycle_number", ASCENDING),
                ("device_id", ASCENDING),
            ],
            unique=True,
            partialFilterExpression={"run_id": {"$exists": True}},
        )
        store = MongoRawTelemetryStore(collection)
        injection_report_collection = mongo_client[
            os.getenv("MONGO_DATABASE", "pid_raw")
        ][os.getenv("MONGO_INJECTION_REPORT_COLLECTION", "injection_reports")]
        injection_report_collection.create_index(
            [("report_id", ASCENDING)],
            unique=True,
        )
        injection_report_collection.create_index(
            [("run_id", ASCENDING), ("cycle_number", ASCENDING)]
        )
        injection_report_store = MongoInjectionReportStore(injection_report_collection)
        raw_topic = os.getenv("KAFKA_RAW_TOPIC", "datacenter.telemetry")
        injection_topic = os.getenv(
            "KAFKA_INJECTION_REPORT_TOPIC",
            "datacenter.injection_report",
        )
        consumer = KafkaConsumer(
            raw_topic,
            injection_topic,
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
            group_id=os.getenv("KAFKA_STORAGE_GROUP_ID", "pid-raw-mongo-storage"),
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=_decode_message,
        )
        consume_raw_messages(consumer, store, injection_report_store)
    finally:
        if consumer is not None:
            consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
