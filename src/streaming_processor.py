from __future__ import annotations

import logging
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from src.spark_rules import calculate_pue, heartbeat_alert, hotspot_for_rack


_LOGGER = logging.getLogger(__name__)
_WINDOW_SECONDS = {1: 60, 5: 300}
_PUE_PERIOD_SECONDS = {"hour": 3600, "day": 86400}


@dataclass(frozen=True)
class ProcessorOutput:
    aggregates: tuple[dict[str, object], ...]
    alerts: tuple[dict[str, object], ...] = ()
    pue: tuple[dict[str, object], ...] = ()


@dataclass
class _Mean:
    total: float = 0.0
    count: int = 0
    latest_at: datetime | None = None

    def add(self, value: float, timestamp: datetime) -> None:
        self.total += value
        self.count += 1
        if self.latest_at is None or timestamp > self.latest_at:
            self.latest_at = timestamp

    @property
    def value(self) -> float | None:
        return self.total / self.count if self.count else None


@dataclass
class _RackWindow:
    inlet: _Mean = field(default_factory=_Mean)
    outlet: _Mean = field(default_factory=_Mean)
    cpu: _Mean = field(default_factory=_Mean)
    outlet_delta: _Mean = field(default_factory=_Mean)
    inlet_max_c: float | None = None
    pdu_power_by_device: dict[str, _Mean] = field(default_factory=dict)
    latest_event_at: datetime | None = None

    def add(
        self,
        device_id: str,
        device_type: str,
        timestamp: datetime,
        inlet_c: float | None,
        outlet_c: float | None,
        cpu_pct: float | None,
        power_kw: float | None,
    ) -> None:
        if self.latest_event_at is None or timestamp > self.latest_event_at:
            self.latest_event_at = timestamp
        if inlet_c is not None:
            self.inlet.add(inlet_c, timestamp)
            self.inlet_max_c = (
                inlet_c
                if self.inlet_max_c is None
                else max(self.inlet_max_c, inlet_c)
            )
        if outlet_c is not None:
            self.outlet.add(outlet_c, timestamp)
        if cpu_pct is not None:
            self.cpu.add(cpu_pct, timestamp)
        if inlet_c is not None and outlet_c is not None:
            self.outlet_delta.add(outlet_c - inlet_c, timestamp)
        if device_type == "pdu" and power_kw is not None:
            self.pdu_power_by_device.setdefault(device_id, _Mean()).add(
                power_kw, timestamp
            )

    @property
    def rack_power_kw(self) -> float | None:
        if not self.pdu_power_by_device:
            return None
        return sum(
            accumulator.value or 0.0
            for accumulator in self.pdu_power_by_device.values()
        )


@dataclass(frozen=True)
class _Telemetry:
    device_id: str
    device_type: str
    rack_id: str
    timestamp: datetime
    inlet_c: float | None
    outlet_c: float | None
    cpu_pct: float | None
    power_kw: float | None


def _number(data: Mapping[str, object], key: str) -> float | None:
    value = data.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def _parse_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def _decode_telemetry(record: Mapping[str, object]) -> _Telemetry | None:
    device_id = record.get("device_id")
    device_type = record.get("device_type")
    rack_id = record.get("rack_id")
    timestamp = _parse_timestamp(record.get("timestamp"))
    data = record.get("data")
    if (
        not isinstance(device_id, str)
        or not isinstance(device_type, str)
        or not isinstance(rack_id, str)
        or timestamp is None
        or not isinstance(data, Mapping)
    ):
        _LOGGER.warning("Skipping malformed telemetry record")
        return None

    unit = data.get("unit")
    inlet_c = _number(data, "inlet_temp_c")
    outlet_c = _number(data, "outlet_temp_c")
    if unit == "F":
        inlet_c = (inlet_c - 32.0) * 5.0 / 9.0 if inlet_c is not None else None
        outlet_c = (outlet_c - 32.0) * 5.0 / 9.0 if outlet_c is not None else None

    return _Telemetry(
        device_id=device_id,
        device_type=device_type,
        rack_id=rack_id,
        timestamp=timestamp,
        inlet_c=inlet_c,
        outlet_c=outlet_c,
        cpu_pct=_number(data, "cpu_pct"),
        power_kw=_number(data, "power_kw"),
    )


def _window_start(timestamp: datetime, duration_seconds: int) -> datetime:
    epoch_seconds = int(timestamp.timestamp())
    start_seconds = epoch_seconds // duration_seconds * duration_seconds
    return datetime.fromtimestamp(start_seconds, timezone.utc)


def _timestamp_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


class StreamingProcessor:
    """Accumulate Decsa telemetry into event-time windows across Spark batches."""

    def __init__(self) -> None:
        self._rack_windows: dict[
            tuple[int, str, datetime], _RackWindow
        ] = {}
        self._period_power: dict[tuple[str, datetime, str, str], _Mean] = {}
        self._active_hotspots: set[str] = set()
        self._last_seen: dict[str, datetime] = {}
        self._active_heartbeats: set[str] = set()
        self._latest_event_time: datetime | None = None

    def process_batch(
        self,
        records: Iterable[Mapping[str, object]],
        now: datetime | None = None,
    ) -> ProcessorOutput:
        processing_time = now or datetime.now(timezone.utc)
        if processing_time.tzinfo is None or processing_time.utcoffset() is None:
            raise ValueError("The processing timestamp must include a timezone.")
        affected_windows: set[tuple[int, str, datetime]] = set()
        affected_periods: set[tuple[str, datetime]] = set()
        for record in records:
            if not isinstance(record, Mapping):
                _LOGGER.warning("Skipping non-object telemetry record")
                continue
            telemetry = _decode_telemetry(record)
            if telemetry is None:
                continue
            if (
                self._latest_event_time is None
                or telemetry.timestamp > self._latest_event_time
            ):
                self._latest_event_time = telemetry.timestamp
            for window_minutes, duration_seconds in _WINDOW_SECONDS.items():
                window_start = _window_start(
                    telemetry.timestamp, duration_seconds
                )
                key = (window_minutes, telemetry.rack_id, window_start)
                self._rack_windows.setdefault(key, _RackWindow()).add(
                    telemetry.device_id,
                    telemetry.device_type,
                    telemetry.timestamp,
                    telemetry.inlet_c,
                    telemetry.outlet_c,
                    telemetry.cpu_pct,
                    telemetry.power_kw,
                )
                affected_windows.add(key)
            if telemetry.power_kw is not None and telemetry.device_type in (
                "pdu",
                "crac",
            ):
                for period, duration_seconds in _PUE_PERIOD_SECONDS.items():
                    period_start = _window_start(
                        telemetry.timestamp, duration_seconds
                    )
                    period_key = (
                        period,
                        period_start,
                        telemetry.device_type,
                        telemetry.device_id,
                    )
                    self._period_power.setdefault(
                        period_key, _Mean()
                    ).add(telemetry.power_kw, telemetry.timestamp)
                    affected_periods.add((period, period_start))
            self._last_seen[telemetry.device_id] = processing_time

        aggregates = tuple(
            self._aggregate_row(key, self._rack_windows[key])
            for key in sorted(affected_windows)
        )
        alerts = tuple(
            self._hotspot_alerts(affected_windows, processing_time)
            + self._heartbeat_alerts(processing_time)
        )
        pue = tuple(self._pue_rows(affected_periods))
        self._prune_state()
        return ProcessorOutput(
            aggregates=aggregates,
            alerts=alerts,
            pue=pue,
        )

    def _prune_state(self) -> None:
        if self._latest_event_time is None:
            return
        rack_cutoff = self._latest_event_time - timedelta(minutes=5)
        self._rack_windows = {
            key: accumulator
            for key, accumulator in self._rack_windows.items()
            if key[2] + timedelta(minutes=key[0]) > rack_cutoff
        }
        self._period_power = {
            key: accumulator
            for key, accumulator in self._period_power.items()
            if key[1] + timedelta(seconds=_PUE_PERIOD_SECONDS[key[0]])
            > self._latest_event_time
            - timedelta(seconds=2 * _PUE_PERIOD_SECONDS[key[0]])
        }

    def _pue_rows(
        self, affected_periods: set[tuple[str, datetime]]
    ) -> list[dict[str, object]]:
        rows: list[dict[str, object]] = []
        for period, period_start in sorted(affected_periods):
            device_means = {
                (device_type, device_id): accumulator.value
                for (
                    current_period,
                    current_start,
                    device_type,
                    device_id,
                ), accumulator in self._period_power.items()
                if current_period == period and current_start == period_start
            }
            it_readings = [
                value
                for (device_type, _), value in device_means.items()
                if device_type == "pdu" and value is not None
            ]
            cooling_readings = [
                value
                for (device_type, _), value in device_means.items()
                if device_type == "crac" and value is not None
            ]
            if not it_readings or not cooling_readings:
                continue
            it_power_kw = sum(it_readings)
            cooling_power_kw = sum(cooling_readings)
            pue_value = calculate_pue(it_power_kw, cooling_power_kw)
            if pue_value is None:
                continue
            period_end = period_start + timedelta(
                seconds=_PUE_PERIOD_SECONDS[period]
            )
            updated_at = max(
                (
                    accumulator.latest_at
                    for (
                        current_period,
                        current_start,
                        _,
                        _,
                    ), accumulator in self._period_power.items()
                    if current_period == period
                    and current_start == period_start
                    and accumulator.latest_at is not None
                ),
                default=None,
            )
            if updated_at is None:
                continue
            rows.append(
                {
                    "period": period,
                    "window_start": _timestamp_text(period_start),
                    "window_end": _timestamp_text(period_end),
                    "updated_at": _timestamp_text(updated_at),
                    "it_power_kw": it_power_kw,
                    "cooling_power_kw": cooling_power_kw,
                    "pue": pue_value,
                }
            )
        return rows

    def _heartbeat_alerts(
        self, processing_time: datetime
    ) -> list[dict[str, object]]:
        alerts: list[dict[str, object]] = []
        for device_id, last_seen in self._last_seen.items():
            elapsed = max(0.0, (processing_time - last_seen).total_seconds())
            active = heartbeat_alert(elapsed)
            if active and device_id not in self._active_heartbeats:
                self._active_heartbeats.add(device_id)
                alerts.append(
                    {
                        "alert_type": "heartbeat",
                        "status": "active",
                        "device_id": device_id,
                        "last_seen_seconds": int(elapsed),
                        "detected_at": _timestamp_text(processing_time),
                    }
                )
            elif not active and device_id in self._active_heartbeats:
                self._active_heartbeats.remove(device_id)
                alerts.append(
                    {
                        "alert_type": "heartbeat",
                        "status": "recovered",
                        "device_id": device_id,
                        "recovered_at": _timestamp_text(processing_time),
                    }
                )
        return alerts

    def _hotspot_alerts(
        self,
        affected_windows: set[tuple[int, str, datetime]],
        processing_time: datetime,
    ) -> list[dict[str, object]]:
        alerts: list[dict[str, object]] = []
        five_minute_windows = sorted(
            key for key in affected_windows if key[0] == 5
        )
        for key in five_minute_windows:
            _, rack_id, window_start = key
            window_racks = {
                rack_key[1]: accumulator
                for rack_key, accumulator in self._rack_windows.items()
                if rack_key[0] == 5
                and rack_key[2] == window_start
                and accumulator.outlet_delta.value is not None
            }
            if not window_racks:
                continue
            rack_average_delta = sum(
                accumulator.outlet_delta.value or 0.0
                for accumulator in window_racks.values()
            ) / len(window_racks)
            accumulator = window_racks.get(rack_id)
            if accumulator is None or accumulator.inlet.value is None:
                continue
            result = hotspot_for_rack(
                rack_id=rack_id,
                inlet_avg_c=accumulator.inlet.value,
                outlet_minus_inlet_c=accumulator.outlet_delta.value or 0.0,
                rack_average_outlet_minus_inlet_c=rack_average_delta,
            )
            window_end = window_start + timedelta(minutes=5)
            if result["hotspot"] and rack_id not in self._active_hotspots:
                self._active_hotspots.add(rack_id)
                alerts.append(
                    {
                        "alert_type": "hotspot",
                        "status": "active",
                        "window_minutes": 5,
                        "window_start": _timestamp_text(window_start),
                        "window_end": _timestamp_text(window_end),
                        "updated_at": (
                            _timestamp_text(accumulator.latest_event_at)
                            if accumulator.latest_event_at is not None
                            else None
                        ),
                        "detected_at": _timestamp_text(processing_time),
                        **result,
                    }
                )
            elif not result["hotspot"] and rack_id in self._active_hotspots:
                self._active_hotspots.remove(rack_id)
                alerts.append(
                    {
                        "alert_type": "hotspot",
                        "status": "recovered",
                        "window_minutes": 5,
                        "window_start": _timestamp_text(window_start),
                        "window_end": _timestamp_text(window_end),
                        "recovered_at": _timestamp_text(processing_time),
                        **result,
                    }
                )
        return alerts

    @staticmethod
    def _aggregate_row(
        key: tuple[int, str, datetime],
        accumulator: _RackWindow,
    ) -> dict[str, object]:
        window_minutes, rack_id, window_start = key
        window_end = window_start + timedelta(minutes=window_minutes)
        return {
            "window_minutes": window_minutes,
            "rack_id": rack_id,
            "window_start": _timestamp_text(window_start),
            "window_end": _timestamp_text(window_end),
            "updated_at": (
                _timestamp_text(accumulator.latest_event_at)
                if accumulator.latest_event_at is not None
                else None
            ),
            "inlet_avg_c": accumulator.inlet.value,
            "inlet_max_c": accumulator.inlet_max_c,
            "outlet_avg_c": accumulator.outlet.value,
            "outlet_minus_inlet_avg_c": accumulator.outlet_delta.value,
            "cpu_avg_pct": accumulator.cpu.value,
            "power_kw": accumulator.rack_power_kw,
        }
