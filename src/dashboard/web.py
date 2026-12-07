import math
import os
from collections.abc import Callable, Iterable
from datetime import datetime
from typing import Any

from flask import Flask, abort, render_template

from dashboard.data import DashboardSnapshot, HistoricalPoint, build_demo_snapshot
from dashboard.live_snapshot import LiveDashboardSnapshotProvider


_CHART_WIDTH = 720
_CHART_HEIGHT = 260
_LEFT = 58
_RIGHT = 18
_TOP = 20
_BOTTOM = 42


def _is_finite_number(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def _line_chart(
    history: Iterable[HistoricalPoint],
    rack_id: str,
    metric: str,
    title: str,
    unit: str,
) -> dict[str, Any]:
    records = [
        point
        for point in history
        if point.rack_id == rack_id
        and isinstance(point.timestamp, datetime)
        and _is_finite_number(getattr(point, metric))
    ]
    records.sort(key=lambda point: point.timestamp.timestamp())
    values = [float(getattr(point, metric)) for point in records]
    if not values:
        return {"title": title, "unit": unit, "points": (), "line_points": ""}

    times = [point.timestamp.timestamp() for point in records]
    x_min, x_max = min(times), max(times)
    y_min, y_max = min(values), max(values)
    if x_min == x_max:
        x_min -= 0.5
        x_max += 0.5
    if y_min == y_max:
        y_padding = max(abs(y_min) * 0.05, 1)
        y_min -= y_padding
        y_max += y_padding

    plot_width = _CHART_WIDTH - _LEFT - _RIGHT
    plot_height = _CHART_HEIGHT - _TOP - _BOTTOM
    points = []
    for point, timestamp, value in zip(records, times, values):
        x = _LEFT + (timestamp - x_min) / (x_max - x_min) * plot_width
        y = _TOP + (y_max - value) / (y_max - y_min) * plot_height
        points.append(
            {
                "x": round(x, 2),
                "y": round(y, 2),
                "value": value,
                "timestamp": point.timestamp.isoformat(),
                "time_label": point.timestamp.strftime("%m-%d %H:%M"),
            }
        )
    line_points = " ".join(f"{point['x']},{point['y']}" for point in points)
    return {
        "title": title,
        "id": f"{rack_id}-{metric}-history",
        "unit": unit,
        "points": tuple(points),
        "line_points": line_points,
        "minimum": round(y_min, 1),
        "maximum": round(y_max, 1),
    }


def _scatter_chart(
    history: Iterable[HistoricalPoint],
    x_metric: str,
    y_metric: str,
    title: str,
    x_unit: str,
    y_unit: str,
) -> dict[str, Any]:
    records = [
        point
        for point in history
        if _is_finite_number(getattr(point, x_metric))
        and _is_finite_number(getattr(point, y_metric))
    ]
    if not records:
        return {
            "title": title,
            "x_unit": x_unit,
            "y_unit": y_unit,
            "points": (),
        }

    x_values = [float(getattr(point, x_metric)) for point in records]
    y_values = [float(getattr(point, y_metric)) for point in records]
    x_min, x_max = min(x_values), max(x_values)
    y_min, y_max = min(y_values), max(y_values)
    if x_min == x_max:
        x_padding = max(abs(x_min) * 0.05, 1)
        x_min -= x_padding
        x_max += x_padding
    if y_min == y_max:
        y_padding = max(abs(y_min) * 0.05, 1)
        y_min -= y_padding
        y_max += y_padding

    plot_width = _CHART_WIDTH - _LEFT - _RIGHT
    plot_height = _CHART_HEIGHT - _TOP - _BOTTOM
    points = []
    colors = (
        "#4ea1d3",
        "#e07a5f",
        "#81b29a",
        "#b07bac",
        "#f2cc8f",
        "#3d5a80",
    )
    rack_colors = {
        rack_id: colors[index % len(colors)]
        for index, rack_id in enumerate(sorted({point.rack_id for point in records}))
    }
    for point, x_value, y_value in zip(records, x_values, y_values):
        x = _LEFT + (x_value - x_min) / (x_max - x_min) * plot_width
        y = _TOP + (y_max - y_value) / (y_max - y_min) * plot_height
        points.append(
            {
                "x": round(x, 2),
                "y": round(y, 2),
                "x_value": x_value,
                "y_value": y_value,
                "rack_id": point.rack_id,
                "color": rack_colors[point.rack_id],
            }
        )
    return {
        "title": title,
        "id": f"{x_metric}-{y_metric}",
        "x_unit": x_unit,
        "y_unit": y_unit,
        "points": tuple(points),
        "minimum_x": round(x_min, 1),
        "maximum_x": round(x_max, 1),
        "minimum_y": round(y_min, 1),
        "maximum_y": round(y_max, 1),
    }


def create_app(
    snapshot_provider: Callable[[], DashboardSnapshot] | None = None,
) -> Flask:
    app = Flask(__name__)
    app.config["DASHBOARD_MODE"] = os.environ.get("DASHBOARD_MODE", "demo").lower()
    if snapshot_provider is None:
        if app.config["DASHBOARD_MODE"] == "demo":
            snapshot_provider = build_demo_snapshot
        elif app.config["DASHBOARD_MODE"] == "live":
            snapshot_provider = LiveDashboardSnapshotProvider.from_environment()
        else:
            snapshot_provider = build_demo_snapshot

    @app.get("/")
    def dashboard():
        mode = app.config["DASHBOARD_MODE"]
        if mode not in ("demo", "live"):
            abort(
                503,
                description=(
                    "Unsupported dashboard mode. Choose demo or live."
                ),
            )
        snapshot = snapshot_provider()
        if snapshot.mode != mode.upper():
            abort(
                503,
                description=(
                    "The configured dashboard mode does not match the data "
                    "provider; refusing to display fallback data."
                ),
            )
        racks = sorted({point.rack_id for point in snapshot.history})
        metrics = (
            ("CPU", "cpu_pct", "%"),
            ("Suhu", "temperature_c", "°C"),
            ("Daya", "power_kw", "kW"),
        )
        line_charts = tuple(
            _line_chart(
                snapshot.history,
                rack_id,
                metric,
                f"Tren {label} historis untuk {rack_id}",
                unit,
            )
            for rack_id in racks
            for label, metric, unit in metrics
        )
        scatter_charts = (
            _scatter_chart(
                snapshot.history,
                "cpu_pct",
                "temperature_c",
                "Korelasi CPU dan suhu",
                "%",
                "°C",
            ),
            _scatter_chart(
                snapshot.history,
                "cpu_pct",
                "power_kw",
                "Korelasi CPU dan daya",
                "%",
                "kW",
            ),
            _scatter_chart(
                snapshot.history,
                "temperature_c",
                "power_kw",
                "Korelasi suhu dan daya",
                "°C",
                "kW",
            ),
        )
        return render_template(
            "dashboard.html",
            snapshot=snapshot,
            line_charts=line_charts,
            scatter_charts=scatter_charts,
        )

    @app.get("/healthz")
    def healthcheck():
        return "ok", 200

    return app
