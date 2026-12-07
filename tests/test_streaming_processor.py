import unittest
from datetime import datetime, timedelta, timezone

from src.streaming_processor import StreamingProcessor


def telemetry(device_id, device_type, rack_id, timestamp, **data):
    return {
        "device_id": device_id,
        "device_type": device_type,
        "rack_id": rack_id,
        "timestamp": timestamp.isoformat().replace("+00:00", "Z"),
        "data": data,
    }


class StreamingProcessorTests(unittest.TestCase):
    def test_rack_aggregates_accumulate_across_microbatches(self):
        processor = StreamingProcessor()
        start = datetime(2026, 12, 6, 12, 0, 10, tzinfo=timezone.utc)

        processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start,
                    cpu_pct=20.0,
                    inlet_temp_c=20.0,
                    outlet_temp_c=30.0,
                    unit="C",
                ),
                telemetry(
                    "PDU-R1",
                    "pdu",
                    "RACK-01",
                    start,
                    power_kw=2.0,
                ),
            ],
            now=start,
        )
        result = processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start + timedelta(seconds=10),
                    cpu_pct=60.0,
                    inlet_temp_c=30.0,
                    outlet_temp_c=40.0,
                    unit="C",
                ),
                telemetry(
                    "PDU-R1",
                    "pdu",
                    "RACK-01",
                    start + timedelta(seconds=10),
                    power_kw=4.0,
                ),
            ],
            now=start + timedelta(seconds=10),
        )

        one_minute = next(
            row for row in result.aggregates if row["window_minutes"] == 1
        )
        five_minute = next(
            row for row in result.aggregates if row["window_minutes"] == 5
        )

        for aggregate in (one_minute, five_minute):
            self.assertEqual(aggregate["rack_id"], "RACK-01")
            self.assertEqual(aggregate["inlet_avg_c"], 25.0)
            self.assertEqual(aggregate["outlet_avg_c"], 35.0)
            self.assertEqual(aggregate["cpu_avg_pct"], 40.0)
            self.assertEqual(aggregate["power_kw"], 3.0)
        self.assertEqual(one_minute["window_start"], "2026-12-06T12:00:00Z")
        self.assertEqual(one_minute["window_end"], "2026-12-06T12:01:00Z")
        self.assertEqual(
            one_minute["updated_at"], "2026-12-06T12:00:20Z"
        )
        self.assertEqual(five_minute["window_start"], "2026-12-06T12:00:00Z")
        self.assertEqual(five_minute["window_end"], "2026-12-06T12:05:00Z")

    def test_hotspot_alerts_follow_five_minute_window_lifecycle(self):
        processor = StreamingProcessor()
        start = datetime(2026, 12, 6, 12, 0, 10, tzinfo=timezone.utc)

        active = processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start,
                    inlet_temp_c=29.0,
                    outlet_temp_c=39.0,
                    unit="C",
                )
            ],
            now=start,
        )
        recovered = processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start + timedelta(minutes=4),
                    inlet_temp_c=25.0,
                    outlet_temp_c=35.0,
                    unit="C",
                )
            ],
            now=start + timedelta(minutes=4),
        )

        self.assertEqual(
            [(alert["status"], alert["window_minutes"]) for alert in active.alerts],
            [("active", 5)],
        )
        self.assertEqual(
            [
                (alert["status"], alert["window_minutes"])
                for alert in recovered.alerts
            ],
            [("recovered", 5)],
        )

    def test_hotspot_uses_five_minute_average_not_a_single_minute_peak(self):
        processor = StreamingProcessor()
        start = datetime(2026, 12, 6, 12, 0, 10, tzinfo=timezone.utc)
        processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start,
                    inlet_temp_c=24.0,
                    outlet_temp_c=30.0,
                    unit="C",
                )
            ],
            now=start,
        )

        result = processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start + timedelta(minutes=1),
                    inlet_temp_c=30.0,
                    outlet_temp_c=36.0,
                    unit="C",
                )
            ],
            now=start + timedelta(minutes=1),
        )

        one_minute = next(
            row for row in result.aggregates if row["window_minutes"] == 1
        )
        five_minute = next(
            row for row in result.aggregates if row["window_minutes"] == 5
        )
        self.assertEqual(one_minute["inlet_avg_c"], 30.0)
        self.assertEqual(five_minute["inlet_avg_c"], 27.0)
        self.assertEqual(result.alerts, ())

    def test_heartbeat_timeout_is_checked_on_empty_microbatch_and_recovers(self):
        processor = StreamingProcessor()
        start = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
        first_record = telemetry(
            "SRV-R1-01",
            "server",
            "RACK-01",
            start,
            cpu_pct=40.0,
            unit="C",
        )
        processor.process_batch([first_record], now=start)

        missing = processor.process_batch(
            [], now=start + timedelta(seconds=121)
        )
        recovered = processor.process_batch(
            [
                telemetry(
                    "SRV-R1-01",
                    "server",
                    "RACK-01",
                    start + timedelta(seconds=122),
                    cpu_pct=41.0,
                    unit="C",
                )
            ],
            now=start + timedelta(seconds=122),
        )

        self.assertEqual(
            [
                (alert["alert_type"], alert["status"], alert["last_seen_seconds"])
                for alert in missing.alerts
            ],
            [("heartbeat", "active", 121)],
        )
        self.assertEqual(
            [
                (alert["alert_type"], alert["status"])
                for alert in recovered.alerts
            ],
            [("heartbeat", "recovered")],
        )

    def test_pue_accumulates_period_power_across_microbatches(self):
        processor = StreamingProcessor()
        start = datetime(2026, 12, 6, 12, 15, 10, tzinfo=timezone.utc)
        processor.process_batch(
            [
                telemetry(
                    "PDU-R1",
                    "pdu",
                    "RACK-01",
                    start,
                    power_kw=100.0,
                ),
                telemetry(
                    "CRAC-RACK-01",
                    "crac",
                    "RACK-01",
                    start,
                    power_kw=50.0,
                ),
            ],
            now=start,
        )

        result = processor.process_batch(
            [
                telemetry(
                    "PDU-R1",
                    "pdu",
                    "RACK-01",
                    start + timedelta(minutes=1),
                    power_kw=200.0,
                )
            ],
            now=start + timedelta(minutes=1),
        )

        hourly = next(row for row in result.pue if row["period"] == "hour")
        daily = next(row for row in result.pue if row["period"] == "day")
        for period in (hourly, daily):
            self.assertEqual(period["it_power_kw"], 150.0)
            self.assertEqual(period["cooling_power_kw"], 50.0)
            self.assertEqual(period["pue"], 1.333333)
        self.assertEqual(hourly["window_start"], "2026-12-06T12:00:00Z")
        self.assertEqual(hourly["window_end"], "2026-12-06T13:00:00Z")
        self.assertEqual(daily["window_start"], "2026-12-06T00:00:00Z")
        self.assertEqual(daily["window_end"], "2026-12-07T00:00:00Z")


if __name__ == "__main__":
    unittest.main()
