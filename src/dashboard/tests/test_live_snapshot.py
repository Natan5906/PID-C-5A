import unittest
from decimal import Decimal
from datetime import date, datetime, timezone
from unittest.mock import Mock, patch

from dashboard.data import (
    DashboardSnapshot,
    DailyPuePoint,
    InjectionQuality,
    ProblematicRack,
    QualityReportSummary,
    WarehouseSummary,
)
from dashboard.live_snapshot import (
    LiveDashboardSnapshotProvider,
    _load_warehouse_summary,
)
from dashboard.web import create_app


class LiveSnapshotTests(unittest.TestCase):
    def test_warehouse_adapter_accepts_integer_decimal_aggregates(self):
        connection = Mock()
        rack_rows = [
            {
                "rack_id": "RACK-01",
                "location": "Rack 01",
                "alert_count": 3,
                "hotspot_count": Decimal("1"),
                "heartbeat_count": Decimal("2"),
            }
        ]
        with (
            patch.dict(
                "os.environ",
                {"WAREHOUSE_USER": "test", "WAREHOUSE_PASSWORD": "test"},
            ),
            patch(
                "dashboard.live_snapshot.mysql.connector.connect",
                return_value=connection,
            ),
            patch(
                "dashboard.live_snapshot.query_most_problematic_racks",
                return_value=rack_rows,
            ),
            patch(
                "dashboard.live_snapshot.query_daily_pue_trend",
                return_value=[],
            ),
        ):
            summary = _load_warehouse_summary()

        self.assertEqual(summary.problematic_racks[0].hotspot_count, 1)
        self.assertEqual(summary.problematic_racks[0].heartbeat_count, 2)
        connection.close.assert_called_once()

    def test_live_page_combines_kafka_quality_and_seven_day_warehouse_data(self):
        now = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)
        kafka_snapshot = DashboardSnapshot(
            mode="LIVE",
            generated_at=now,
            one_minute=(),
            five_minute=(),
            hotspots=(),
            missing_heartbeats=(),
            pue_hourly=None,
            pue_daily=None,
            history=(),
            source_status="connected",
        )
        quality_report = QualityReportSummary(
            report_id="pid_telemetry_etl:manual-1",
            window_start=datetime(2026, 11, 30, tzinfo=timezone.utc),
            window_end=now,
            injections=(
                InjectionQuality("counter_reset", 4, 3),
                InjectionQuality("unit_inconsistent", 5, 5),
                InjectionQuality("heartbeat_missing", 2, 1),
            ),
        )
        warehouse_summary = WarehouseSummary(
            problematic_racks=(
                ProblematicRack("RACK-01", "Rack 01", 7, 5, 2),
            ),
            daily_pue_trend=(DailyPuePoint(date(2026, 12, 7), 1.4, 25.0),),
        )
        provider = LiveDashboardSnapshotProvider(
            kafka_provider=lambda: kafka_snapshot,
            quality_report_loader=lambda: quality_report,
            warehouse_summary_loader=lambda: warehouse_summary,
        )
        with patch.dict("os.environ", {"DASHBOARD_MODE": "live"}):
            app = create_app(provider)
        app.testing = True

        response = app.test_client().get("/")
        page = response.get_data(as_text=True)

        self.assertEqual(response.status_code, 200)
        self.assertIn("pid_telemetry_etl:manual-1", page)
        self.assertIn("Inserted", page)
        self.assertIn("Captured", page)
        self.assertIn("Counter reset", page)
        self.assertIn("RACK-01", page)
        self.assertIn("Ringkasan warehouse 7 hari", page)
        self.assertIn("Tren PUE harian", page)
        self.assertIn("1.40", page)
        self.assertNotIn("MODE DEMO", page)
        self.assertNotIn("Tren historis sintetis", page)

    def test_live_provider_keeps_kafka_snapshot_when_warehouse_is_empty(self):
        kafka_snapshot = DashboardSnapshot(
            mode="LIVE",
            generated_at=datetime.now(timezone.utc),
            one_minute=(),
            five_minute=(),
            hotspots=(),
            missing_heartbeats=(),
            pue_hourly=None,
            pue_daily=None,
            history=(),
            source_status="waiting",
        )
        provider = LiveDashboardSnapshotProvider(
            kafka_provider=lambda: kafka_snapshot,
            quality_report_loader=lambda: None,
            warehouse_summary_loader=WarehouseSummary,
        )

        snapshot = provider()

        self.assertEqual(snapshot.source_status, "waiting")
        self.assertIsNone(snapshot.quality_report)
        self.assertEqual(snapshot.quality_status, "waiting")
        self.assertEqual(snapshot.warehouse_status, "connected")
        self.assertEqual(snapshot.problematic_racks, ())
        self.assertEqual(snapshot.daily_pue_trend, ())


if __name__ == "__main__":
    unittest.main()
