import unittest
from datetime import datetime, timedelta, timezone

from dashboard.data import build_demo_snapshot


class DemoSnapshotTests(unittest.TestCase):
    def test_demo_snapshot_has_labeled_one_and_five_minute_views(self):
        now = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)

        snapshot = build_demo_snapshot(now)

        self.assertEqual(snapshot.mode, "DEMO")
        self.assertEqual(snapshot.generated_at, now)
        self.assertTrue(snapshot.one_minute)
        self.assertTrue(snapshot.five_minute)
        self.assertTrue(all(row.window_minutes == 1 for row in snapshot.one_minute))
        self.assertTrue(all(row.window_minutes == 5 for row in snapshot.five_minute))

    def test_demo_snapshot_contains_hotspot_and_overdue_heartbeat_alerts(self):
        now = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)

        snapshot = build_demo_snapshot(now)

        self.assertTrue(
            any(
                alert.window_minutes == 5
                and alert.average_inlet_c > alert.threshold_c
                for alert in snapshot.hotspots
            )
        )
        self.assertTrue(
            any(
                alert.seconds_since_last_seen > 120
                and alert.last_seen_at < now - timedelta(minutes=2)
                for alert in snapshot.missing_heartbeats
            )
        )

    def test_demo_snapshot_has_hourly_daily_pue_and_historical_correlations(self):
        now = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)

        snapshot = build_demo_snapshot(now)

        self.assertGreater(snapshot.pue_hourly, 0)
        self.assertGreater(snapshot.pue_daily, 0)
        self.assertEqual(len(snapshot.history), 72)
        self.assertTrue(
            all(
                isinstance(point.cpu_pct, float)
                and isinstance(point.temperature_c, float)
                and isinstance(point.power_kw, float)
                for point in snapshot.history
            )
        )


if __name__ == "__main__":
    unittest.main()
