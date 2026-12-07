import json
import logging
import math
import os
import threading
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from kafka.errors import KafkaError

from dashboard.data import (
    DashboardSnapshot,
    Hotspot,
    HotspotEvent,
    MissingHeartbeat,
    RackAggregate,
)


_LOGGER = logging.getLogger(__name__)
_POLL_BATCH_SIZE = 500
_MAX_HISTORY_RECORDS_PER_REQUEST = 5_000
_HOTSPOT_HISTORY = timedelta(hours=24)


def _finite_number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def _timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    normalized = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


class KafkaSnapshotProvider:
    def __init__(
        self,
        bootstrap_servers: str,
        aggregate_topic: str,
        alert_topic: str,
        pue_topic: str,
        group_id: str,
        consumer_factory: Callable[..., Any] | None = None,
        poll_timeout_ms: int = 250,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topics = (aggregate_topic, alert_topic, pue_topic)
        self._group_id = group_id
        self._consumer_factory = consumer_factory
        self._poll_timeout_ms = poll_timeout_ms
        self._consumer: Any | None = None
        self._history_consumer: Any | None = None
        self._lock = threading.Lock()
        self._aggregates: dict[tuple[str, int], RackAggregate] = {}
        self._hotspots: dict[str, Hotspot] = {}
        self._recent_hotspots: dict[
            tuple[str, str, datetime], HotspotEvent
        ] = {}
        self._heartbeats: dict[str, MissingHeartbeat] = {}
        self._pue: dict[str, tuple[datetime | None, float]] = {}
        self._last_received_at: datetime | None = None
        self._last_error: str | None = None

    @classmethod
    def from_environment(cls) -> "KafkaSnapshotProvider":
        return cls(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092"),
            aggregate_topic=os.environ.get(
                "KAFKA_AGGREGATE_TOPIC", "datacenter.rack.aggregate"
            ),
            alert_topic=os.environ.get("KAFKA_ALERT_TOPIC", "datacenter.alert"),
            pue_topic=os.environ.get("KAFKA_PUE_TOPIC", "datacenter.pue"),
            group_id=os.environ.get("DASHBOARD_KAFKA_GROUP_ID", "pid-dashboard-live"),
        )

    def __call__(self) -> DashboardSnapshot:
        with self._lock:
            status = "waiting"
            try:
                consumer = self._get_aggregate_consumer()
                batches = consumer.poll(
                    timeout_ms=self._poll_timeout_ms,
                    max_records=_POLL_BATCH_SIZE,
                )
                self._apply_batches(batches)

                history_consumer = self._get_history_consumer()
                history_record_count = 0
                while history_record_count < _MAX_HISTORY_RECORDS_PER_REQUEST:
                    batch_limit = min(
                        _POLL_BATCH_SIZE,
                        _MAX_HISTORY_RECORDS_PER_REQUEST - history_record_count,
                    )
                    history_batches = history_consumer.poll(
                        timeout_ms=(
                            self._poll_timeout_ms
                            if history_record_count == 0
                            else 0
                        ),
                        max_records=batch_limit,
                    )
                    batch_record_count = self._record_count(history_batches)
                    self._apply_batches(history_batches)
                    history_record_count += batch_record_count
                    if batch_record_count < batch_limit:
                        break

                self._last_error = None
                status = (
                    "connected"
                    if self._last_received_at is not None
                    else "waiting"
                )
            except (KafkaError, OSError, TimeoutError) as error:
                self._last_error = str(error)
                _LOGGER.warning(
                    "Dashboard could not read configured Kafka output topics",
                    exc_info=True,
                )
                self._close_consumer()
                status = "unavailable"
            return self._snapshot(status)

    def close(self) -> None:
        with self._lock:
            self._close_consumer()

    def _get_aggregate_consumer(self) -> Any:
        if self._consumer is None:
            factory = self._consumer_factory
            if factory is None:
                from kafka import KafkaConsumer

                factory = KafkaConsumer
            self._consumer = factory(
                self._topics[0],
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                api_version_auto_timeout_ms=3000,
            )
        return self._consumer

    def _get_history_consumer(self) -> Any:
        if self._history_consumer is None:
            factory = self._consumer_factory
            if factory is None:
                from kafka import KafkaConsumer

                factory = KafkaConsumer
            self._history_consumer = factory(
                self._topics[1],
                self._topics[2],
                bootstrap_servers=self._bootstrap_servers,
                group_id=f"{self._group_id}-history-v1",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                api_version_auto_timeout_ms=3000,
            )
        return self._history_consumer

    def _close_consumer(self) -> None:
        if self._consumer is not None:
            self._consumer.close()
            self._consumer = None
        if self._history_consumer is not None:
            self._history_consumer.close()
            self._history_consumer = None

    @staticmethod
    def _record_count(batches: Mapping[object, list[Any]]) -> int:
        return sum(len(records) for records in batches.values())

    def _apply_batches(self, batches: Mapping[object, list[Any]]) -> None:
        for topic_partition, records in batches.items():
            topic = getattr(topic_partition, "topic", topic_partition)
            for record in records:
                self._apply_record(topic, record.value)

    def _apply_record(self, topic: object, value: object) -> None:
        try:
            if isinstance(value, bytes):
                payload = json.loads(value.decode("utf-8"))
            elif isinstance(value, str):
                payload = json.loads(value)
            elif isinstance(value, Mapping):
                payload = value
            else:
                raise ValueError("Kafka record value must be JSON.")
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            _LOGGER.warning("Skipping malformed dashboard Kafka record")
            return
        if not isinstance(payload, Mapping):
            _LOGGER.warning("Skipping non-object dashboard Kafka record")
            return

        received_at = datetime.now(timezone.utc)
        if topic == self._topics[0]:
            self._apply_aggregate(payload)
        elif topic == self._topics[1]:
            self._apply_alert(payload, received_at)
        elif topic == self._topics[2]:
            self._apply_pue(payload)
        else:
            return
        self._last_received_at = received_at

    def _apply_aggregate(self, payload: Mapping[str, Any]) -> None:
        rack_id = payload.get("rack_id")
        window_minutes = payload.get("window_minutes")
        observed_at = _timestamp(payload.get("updated_at")) or _timestamp(
            payload.get("window_end")
        )
        if (
            not isinstance(rack_id, str)
            or isinstance(window_minutes, bool)
            or window_minutes not in (1, 5)
            or observed_at is None
        ):
            _LOGGER.warning("Skipping malformed rack aggregate Kafka record")
            return

        aggregate = RackAggregate(
            window_minutes=window_minutes,
            observed_at=observed_at,
            rack_id=rack_id,
            inlet_c=_finite_number(payload.get("inlet_avg_c")),
            outlet_c=_finite_number(payload.get("outlet_avg_c")),
            cpu_pct=_finite_number(payload.get("cpu_avg_pct")),
            power_kw=_finite_number(payload.get("power_kw")),
        )
        key = (rack_id, window_minutes)
        current = self._aggregates.get(key)
        if current is None or aggregate.observed_at >= current.observed_at:
            self._aggregates[key] = aggregate

    def _apply_alert(
        self, payload: Mapping[str, Any], received_at: datetime
    ) -> None:
        alert_type = payload.get("alert_type")
        status = payload.get("status")
        if alert_type == "hotspot" and isinstance(payload.get("rack_id"), str):
            rack_id = payload["rack_id"]
            if status in ("active", "recovered"):
                event_time = (
                    _timestamp(payload.get("detected_at"))
                    if status == "active"
                    else _timestamp(payload.get("recovered_at"))
                ) or _timestamp(payload.get("updated_at")) or received_at
                reasons = payload.get("reasons")
                threshold = (
                    27.0
                    if isinstance(reasons, (list, tuple))
                    and "inlet_avg_above_27c" in reasons
                    else None
                )
                active_hotspot = self._hotspots.get(rack_id)
                if (
                    threshold is None
                    and status == "recovered"
                    and active_hotspot is not None
                ):
                    threshold = active_hotspot.threshold_c
                window_minutes = payload.get("window_minutes")
                if (
                    isinstance(window_minutes, bool)
                    or not isinstance(window_minutes, int)
                ):
                    window_minutes = None
                event = HotspotEvent(
                    rack_id=rack_id,
                    status=status,
                    occurred_at=event_time,
                    window_minutes=window_minutes,
                    average_inlet_c=_finite_number(payload.get("inlet_avg_c")),
                    threshold_c=threshold,
                )
                self._recent_hotspots[
                    (rack_id, status, event_time)
                ] = event
            if status == "recovered":
                self._hotspots.pop(rack_id, None)
            elif status == "active":
                self._hotspots[rack_id] = Hotspot(
                    rack_id=rack_id,
                    window_minutes=window_minutes,
                    average_inlet_c=_finite_number(payload.get("inlet_avg_c")),
                    threshold_c=threshold,
                )
        elif alert_type == "heartbeat" and isinstance(
            payload.get("device_id"), str
        ):
            device_id = payload["device_id"]
            if status == "recovered":
                self._heartbeats.pop(device_id, None)
            elif status == "active":
                seconds = _finite_number(payload.get("last_seen_seconds"))
                if seconds is None:
                    _LOGGER.warning("Skipping heartbeat alert without elapsed time")
                    return
                detected_at = _timestamp(payload.get("detected_at")) or received_at
                self._heartbeats[device_id] = MissingHeartbeat(
                    device_id=device_id,
                    last_seen_at=detected_at - timedelta(seconds=seconds),
                    seconds_since_last_seen=round(seconds),
                )

    def _apply_pue(self, payload: Mapping[str, Any]) -> None:
        period = payload.get("period")
        value = _finite_number(payload.get("pue"))
        observed_at = _timestamp(payload.get("updated_at")) or _timestamp(
            payload.get("window_end")
        )
        if period not in ("hour", "day") or value is None or observed_at is None:
            _LOGGER.warning("Skipping malformed PUE Kafka record")
            return
        current = self._pue.get(period)
        if current is None or current[0] is None or observed_at >= current[0]:
            self._pue[period] = (observed_at, value)

    def _snapshot(self, status: str) -> DashboardSnapshot:
        generated_at = datetime.now(timezone.utc)
        recent_cutoff = generated_at - _HOTSPOT_HISTORY
        expired_events = [
            key
            for key, event in self._recent_hotspots.items()
            if event.occurred_at < recent_cutoff
        ]
        for key in expired_events:
            del self._recent_hotspots[key]
        recent_hotspots = tuple(
            sorted(
                self._recent_hotspots.values(),
                key=lambda event: event.occurred_at,
                reverse=True,
            )
        )
        if status == "unavailable":
            message = (
                f"Kafka unavailable: {self._last_error}. No demo fallback is used; "
                "cached Kafka values may be stale."
            )
        elif self._last_received_at is None:
            message = (
                "Kafka is reachable, but no output records have been received yet."
            )
        else:
            message = None
        return DashboardSnapshot(
            mode="LIVE",
            generated_at=generated_at,
            one_minute=tuple(
                sorted(
                    (item for item in self._aggregates.values() if item.window_minutes == 1),
                    key=lambda item: item.rack_id,
                )
            ),
            five_minute=tuple(
                sorted(
                    (item for item in self._aggregates.values() if item.window_minutes == 5),
                    key=lambda item: item.rack_id,
                )
            ),
            hotspots=tuple(self._hotspots.values()),
            missing_heartbeats=tuple(self._heartbeats.values()),
            pue_hourly=self._pue.get("hour", (None, None))[1],
            pue_daily=self._pue.get("day", (None, None))[1],
            history=(),
            recent_hotspots=recent_hotspots,
            source_status=status,
            source_message=message,
            source_last_received_at=self._last_received_at,
        )
