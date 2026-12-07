import re
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from html.parser import HTMLParser
from unittest.mock import patch

from dashboard.data import HistoricalPoint, build_demo_snapshot
from dashboard.web import create_app


class DashboardMarkup(HTMLParser):
    def __init__(self):
        super().__init__()
        self.svg_labels = []
        self.points_by_chart = {}
        self.coordinates_by_chart = {}
        self.polyline_count = 0

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "svg":
            self.svg_labels.append(attributes.get("aria-label", ""))
        elif tag == "circle" and attributes.get("class") == "data-point":
            chart_name = attributes.get("data-chart", "")
            self.points_by_chart[chart_name] = (
                self.points_by_chart.get(chart_name, 0) + 1
            )
            self.coordinates_by_chart.setdefault(chart_name, []).append(
                (attributes.get("cx"), attributes.get("cy"))
            )
        elif tag == "polyline" and attributes.get("class") == "data-line":
            self.polyline_count += 1


class FlaskDashboardTests(unittest.TestCase):
    def make_client(self, snapshot):
        app = create_app(lambda: snapshot)
        app.testing = True
        return app.test_client()

    def test_dashboard_renders_demo_sections_and_real_chart_marks(self):
        client = self.make_client(build_demo_snapshot(datetime.now(timezone.utc)))

        response = client.get("/")

        self.assertEqual(response.status_code, 200)
        page = response.get_data(as_text=True)
        self.assertIn("MODE DEMO", page)
        self.assertIn("Agregat 1 menit", page)
        self.assertIn("Agregat 5 menit", page)
        self.assertIn("Hotspot", page)
        self.assertIn("Heartbeat hilang", page)
        self.assertIn("PUE per jam", page)
        self.assertIn("PUE per hari", page)
        self.assertIn("Tren historis", page)
        self.assertIn("Korelasi CPU, suhu, dan daya", page)

        markup = DashboardMarkup()
        markup.feed(page)

        self.assertIn("Tren CPU historis untuk R01", markup.svg_labels)
        self.assertIn("Korelasi CPU dan suhu", markup.svg_labels)
        self.assertGreater(markup.points_by_chart["R01-cpu_pct-history"], 1)
        self.assertGreater(markup.points_by_chart["cpu_pct-temperature_c"], 1)
        self.assertGreater(
            len(set(markup.coordinates_by_chart["R01-cpu_pct-history"])), 1
        )
        for chart_coordinates in markup.coordinates_by_chart.values():
            for x_coordinate, y_coordinate in chart_coordinates:
                self.assertGreaterEqual(float(x_coordinate), 58)
                self.assertLessEqual(float(x_coordinate), 702)
                self.assertGreaterEqual(float(y_coordinate), 20)
                self.assertLessEqual(float(y_coordinate), 218)
        self.assertGreater(markup.polyline_count, 0)

    def test_dashboard_shows_empty_states_when_snapshot_has_no_data(self):
        snapshot = replace(
            build_demo_snapshot(datetime.now(timezone.utc)),
            one_minute=(),
            five_minute=(),
            hotspots=(),
            missing_heartbeats=(),
            pue_hourly=None,
            pue_daily=None,
            history=(),
        )

        response = self.make_client(snapshot).get("/")
        page = response.get_data(as_text=True)

        self.assertEqual(response.status_code, 200)
        self.assertIn("Belum ada data untuk agregat 1 menit.", page)
        self.assertIn("Belum ada data untuk agregat 5 menit.", page)
        self.assertIn("Belum ada hotspot aktif.", page)
        self.assertIn("Belum ada heartbeat hilang.", page)
        self.assertIn("PUE belum tersedia.", page)
        self.assertIn("Belum ada data historis untuk grafik.", page)
        self.assertNotIn('class="data-point"', page)
        self.assertNotRegex(page, re.compile(r"(?:NaN|Infinity)"))

    def test_dashboard_excludes_null_values_from_chart_coordinates(self):
        now = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        snapshot = build_demo_snapshot(now)
        valid = HistoricalPoint(now, "R01", 55.0, 25.0, 3.2)
        missing_cpu = HistoricalPoint(now, "R01", None, 26.0, 3.4)
        missing_temperature = HistoricalPoint(now, "R01", 60.0, None, 3.5)
        missing_power = HistoricalPoint(now, "R01", 62.0, 27.0, None)
        snapshot = replace(
            snapshot,
            pue_hourly=None,
            pue_daily=None,
            history=(valid, missing_cpu, missing_temperature, missing_power),
        )

        response = self.make_client(snapshot).get("/")
        page = response.get_data(as_text=True)

        self.assertEqual(response.status_code, 200)
        self.assertIn("PUE belum tersedia.", page)
        self.assertIn("Tren CPU historis untuk R01", page)
        self.assertIn("Korelasi CPU dan suhu", page)
        markup = DashboardMarkup()
        markup.feed(page)
        self.assertEqual(markup.points_by_chart["R01-cpu_pct-history"], 3)
        self.assertEqual(markup.points_by_chart["cpu_pct-temperature_c"], 2)
        self.assertNotRegex(page, re.compile(r"(?:NaN|Infinity|null</(?:text|tspan))"))

    def test_dashboard_refuses_unsupported_mode(self):
        with patch.dict("os.environ", {"DASHBOARD_MODE": "unknown"}):
            client = self.make_client(build_demo_snapshot())

        response = client.get("/")

        self.assertEqual(response.status_code, 503)
        self.assertIn(b"Unsupported dashboard mode", response.data)


if __name__ == "__main__":
    unittest.main()
