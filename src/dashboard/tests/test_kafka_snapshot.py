import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from dashboard.data import DashboardSnapshot, HotspotEvent, RackAggregate
from dashboard.kafka_snapshot import KafkaSnapshotProvider
from dashboard.web import create_app


class KafkaRecord:
    def __init__(self, value):
        self.value = json.dumps(value).encode("utf-8")


class FakeKafkaConsumer:
    def __init__(self, batches, topics):
        filtered_batches = []
        for batch in batches:
            filtered_batch = {
                topic: records
                for topic, records in batch.items()
                if topic in topics
            }
            if filtered_batch:
                filtered_batches.append(filtered_batch)
        self.batches = iter(filtered_batches)

    def poll(self, timeout_ms, max_records):
        return next(self.batches, {})

    def close(self):
        pass


class KafkaSnapshotTests(unittest.TestCase):
    def make_provider(self, batches):
        return KafkaSnapshotProvider(
            bootstrap_servers="kafka:29092",
            aggregate_topic="datacenter.rack.aggregate",
            alert_topic="datacenter.alert",
            pue_topic="datacenter.pue",
            group_id="dashboard-test",
            consumer_factory=lambda *topics, **_kwargs: FakeKafkaConsumer(
                batches, topics
            ),
            poll_timeout_ms=0,
        )

    def test_provider_maps_spark_topic_records_and_leaves_telemetry_history_empty(self):
        provider = self.make_provider(
            [
                {
                    "datacenter.rack.aggregate": [
                        KafkaRecord(
                            {
                                "window_minutes": 1,
                                "rack_id": "RACK-01",
                                "window_start": "2026-12-06 08:00:00",
                                "window_end": "2026-12-06 08:01:00",
                                "updated_at": "2026-12-06T08:00:45Z",
                                "inlet_avg_c": 25.5,
                                "inlet_max_c": 26.0,
                                "outlet_avg_c": 34.0,
                                "cpu_avg_pct": 70.0,
                                "power_kw": 4.8,
                            }
                        ),
                        KafkaRecord(
                            {
                                "window_minutes": 5,
                                "rack_id": "RACK-01",
                                "window_start": "2026-12-06 08:00:00",
                                "window_end": "2026-12-06 08:05:00",
                                "updated_at": "2026-12-06T08:00:45Z",
                                "inlet_avg_c": 25.0,
                                "inlet_max_c": 26.0,
                                "outlet_avg_c": 33.5,
                                "cpu_avg_pct": 68.0,
                            }
                        ),
                    ],
                    "datacenter.alert": [
                        KafkaRecord(
                            {
                                "alert_type": "hotspot",
                                "status": "active",
                                "rack_id": "RACK-01",
                                "inlet_avg_c": 28.1,
                                "detected_at": datetime.now(timezone.utc).isoformat(),
                                "window_minutes": 5,
                            }
                        ),
                        KafkaRecord(
                            {
                                "alert_type": "heartbeat",
                                "status": "active",
                                "device_id": "SRV-R1-01",
                                "last_seen_seconds": 130,
                                "detected_at": "2026-12-06T08:05:00Z",
                            }
                        ),
                    ],
                    "datacenter.pue": [
                        KafkaRecord(
                            {
                                "period": "hour",
                                "window_end": "2026-12-06 08:00:00",
                                "updated_at": "2026-12-06T08:00:45Z",
                                "pue": 1.4,
                            }
                        ),
                        KafkaRecord(
                            {
                                "period": "day",
                                "window_end": "2026-12-06 08:00:00",
                                "updated_at": "2026-12-06T08:00:45Z",
                                "pue": 1.5,
                            }
                        ),
                    ],
                }
            ]
        )

        snapshot = provider()

        self.assertEqual(snapshot.mode, "LIVE")
        self.assertEqual(snapshot.source_status, "connected")
        self.assertEqual(len(snapshot.one_minute), 1)
        self.assertEqual(snapshot.one_minute[0].rack_id, "RACK-01")
        self.assertEqual(snapshot.one_minute[0].inlet_c, 25.5)
        self.assertEqual(snapshot.one_minute[0].cpu_pct, 70.0)
        self.assertEqual(snapshot.one_minute[0].power_kw, 4.8)
        self.assertEqual(
            snapshot.one_minute[0].observed_at,
            datetime(2026, 12, 6, 8, 0, 45, tzinfo=timezone.utc),
        )
        self.assertEqual(len(snapshot.five_minute), 1)
        self.assertEqual(snapshot.five_minute[0].observed_at.tzinfo, timezone.utc)
        self.assertEqual(len(snapshot.hotspots), 1)
        self.assertEqual(len(snapshot.recent_hotspots), 1)
        self.assertEqual(len(snapshot.missing_heartbeats), 1)
        self.assertEqual(snapshot.missing_heartbeats[0].device_id, "SRV-R1-01")
        self.assertEqual(snapshot.pue_hourly, 1.4)
        self.assertEqual(snapshot.pue_daily, 1.5)
        self.assertEqual(snapshot.history, ())

    def test_provider_applies_heartbeat_and_hotspot_recovery(self):
        now = datetime.now(timezone.utc)
        detected_at = now - timedelta(minutes=2)
        recovered_at = now - timedelta(minutes=1)
        provider = self.make_provider(
            [
                {
                    "datacenter.alert": [
                        KafkaRecord(
                            {
                                "alert_type": "hotspot",
                                "status": "active",
                                "rack_id": "RACK-01",
                                "inlet_avg_c": 28.1,
                                "reasons": ["inlet_avg_above_27c"],
                                "detected_at": detected_at.isoformat(),
                            }
                        ),
                        KafkaRecord(
                            {
                                "alert_type": "heartbeat",
                                "status": "active",
                                "device_id": "SRV-R1-01",
                                "last_seen_seconds": 130,
                            }
                        ),
                    ]
                },
                {
                    "datacenter.alert": [
                        KafkaRecord(
                            {
                                "alert_type": "heartbeat",
                                "status": "recovered",
                                "device_id": "SRV-R1-01",
                                "recovered_at": recovered_at.isoformat(),
                            }
                        ),
                        KafkaRecord(
                            {
                                "alert_type": "hotspot",
                                "status": "recovered",
                                "rack_id": "RACK-01",
                                "inlet_avg_c": 26.5,
                                "window_minutes": 5,
                                "recovered_at": recovered_at.isoformat(),
                            }
                        ),
                    ]
                },
            ]
        )

        active = provider()
        recovered = provider()

        self.assertEqual(len(active.missing_heartbeats), 1)
        self.assertEqual(recovered.missing_heartbeats, ())
        self.assertEqual(recovered.hotspots, ())
        self.assertEqual(
            [(event.status, event.rack_id) for event in recovered.recent_hotspots],
            [("recovered", "RACK-01"), ("active", "RACK-01")],
        )
        self.assertEqual(recovered.recent_hotspots[0].threshold_c, 27.0)

    def test_provider_excludes_hotspot_events_older_than_24_hours(self):
        old_event = datetime.now(timezone.utc) - timedelta(hours=25)
        provider = self.make_provider(
            [
                {
                    "datacenter.alert": [
                        KafkaRecord(
                            {
                                "alert_type": "hotspot",
                                "status": "active",
                                "rack_id": "RACK-OLD",
                                "inlet_avg_c": 28.1,
                                "detected_at": old_event.isoformat(),
                                "window_minutes": 5,
                            }
                        )
                    ]
                }
            ]
        )

        snapshot = provider()

        self.assertEqual(snapshot.recent_hotspots, ())

    def test_history_consumer_replays_alerts_and_pue_without_committing_offsets(self):
        calls = []

        def consumer_factory(*topics, **kwargs):
            calls.append((topics, kwargs))
            return FakeKafkaConsumer([], topics)

        provider = KafkaSnapshotProvider(
            bootstrap_servers="kafka:29092",
            aggregate_topic="datacenter.rack.aggregate",
            alert_topic="datacenter.alert",
            pue_topic="datacenter.pue",
            group_id="dashboard-test",
            consumer_factory=consumer_factory,
            poll_timeout_ms=0,
        )

        provider()

        history_call = next(
            call for call in calls if "datacenter.alert" in call[0]
        )
        self.assertEqual(
            history_call[0], ("datacenter.alert", "datacenter.pue")
        )
        self.assertEqual(
            history_call[1]["group_id"], "dashboard-test-history-v1"
        )
        self.assertEqual(history_call[1]["auto_offset_reset"], "earliest")
        self.assertFalse(history_call[1]["enable_auto_commit"])

    def test_provider_handles_nullable_hotspot_fields(self):
        provider = self.make_provider(
            [
                {
                    "datacenter.alert": [
                        KafkaRecord(
                            {
                                "alert_type": "hotspot",
                                "status": "active",
                                "rack_id": "RACK-01",
                                "window_minutes": None,
                                "inlet_avg_c": None,
                                "reasons": None,
                            }
                        )
                    ]
                }
            ]
        )

        snapshot = provider()

        self.assertEqual(snapshot.source_status, "connected")
        self.assertEqual(len(snapshot.hotspots), 1)
        self.assertIsNone(snapshot.hotspots[0].window_minutes)
        self.assertIsNone(snapshot.hotspots[0].average_inlet_c)
        self.assertIsNone(snapshot.hotspots[0].threshold_c)

    def test_provider_reports_unavailable_kafka_without_demo_fallback(self):
        def fail_consumer(*_args, **_kwargs):
            raise OSError("broker unavailable")

        provider = KafkaSnapshotProvider(
            bootstrap_servers="kafka:29092",
            aggregate_topic="datacenter.rack.aggregate",
            alert_topic="datacenter.alert",
            pue_topic="datacenter.pue",
            group_id="dashboard-test",
            consumer_factory=fail_consumer,
            poll_timeout_ms=0,
        )

        snapshot = provider()

        self.assertEqual(snapshot.mode, "LIVE")
        self.assertEqual(snapshot.source_status, "unavailable")
        self.assertEqual(snapshot.one_minute, ())
        self.assertEqual(snapshot.history, ())
        self.assertIn("broker unavailable", snapshot.source_message)

    def test_flask_live_page_does_not_render_demo_as_fallback(self):
        now = datetime.now(timezone.utc)
        live_snapshot = DashboardSnapshot(
            mode="LIVE",
            generated_at=now,
            one_minute=(),
            five_minute=(),
            hotspots=(),
            missing_heartbeats=(),
            pue_hourly=None,
            pue_daily=None,
            history=(),
            source_status="waiting",
            source_message="Kafka reachable; waiting for output.",
        )
        with patch.dict("os.environ", {"DASHBOARD_MODE": "live"}):
            app = create_app(lambda: live_snapshot)
        app.testing = True

        response = app.test_client().get("/")

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"LIVE", response.data)
        self.assertIn(b"waiting for output", response.data)
        self.assertNotIn(b"MODE DEMO", response.data)
        self.assertIn(b"Belum ada data historis", response.data)

    def test_flask_live_page_renders_snapshot_values_without_demo_labels(self):
        now = datetime.now(timezone.utc)
        live_snapshot = DashboardSnapshot(
            mode="LIVE",
            generated_at=now,
            one_minute=(
                RackAggregate(1, now, "RACK-LIVE", 25.5, 33.0, 72.0, None),
            ),
            five_minute=(),
            hotspots=(),
            missing_heartbeats=(),
            pue_hourly=1.4,
            pue_daily=1.5,
            history=(),
            recent_hotspots=(
                HotspotEvent(
                    rack_id="RACK-LIVE",
                    status="recovered",
                    occurred_at=now,
                    window_minutes=5,
                    average_inlet_c=26.5,
                    threshold_c=27.0,
                ),
            ),
            source_status="connected",
            source_message=None,
            source_last_received_at=now,
        )
        with patch.dict("os.environ", {"DASHBOARD_MODE": "live"}):
            app = create_app(lambda: live_snapshot)

        response = app.test_client().get("/")

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"RACK-LIVE", response.data)
        self.assertIn(b"25.5", response.data)
        self.assertIn(b"1.40", response.data)
        self.assertIn(b"1.50", response.data)
        self.assertIn(b"PUE per jam", response.data)
        self.assertIn(b"Event hotspot 24 jam", response.data)
        self.assertIn(b"Pulih", response.data)
        self.assertNotIn(b"PUE per jam (contoh)", response.data)
        self.assertNotIn(b"MODE DEMO", response.data)


if __name__ == "__main__":
    unittest.main()
