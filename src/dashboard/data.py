from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Literal


@dataclass(frozen=True)
class RackAggregate:
    window_minutes: int
    observed_at: datetime
    rack_id: str
    inlet_c: float | None
    outlet_c: float | None
    cpu_pct: float | None
    power_kw: float | None


@dataclass(frozen=True)
class Hotspot:
    rack_id: str
    window_minutes: int | None
    average_inlet_c: float | None
    threshold_c: float | None


@dataclass(frozen=True)
class HotspotEvent:
    rack_id: str
    status: Literal["active", "recovered"]
    occurred_at: datetime
    window_minutes: int | None
    average_inlet_c: float | None
    threshold_c: float | None


@dataclass(frozen=True)
class MissingHeartbeat:
    device_id: str
    last_seen_at: datetime
    seconds_since_last_seen: int


@dataclass(frozen=True)
class HistoricalPoint:
    timestamp: datetime
    rack_id: str
    cpu_pct: float | None
    temperature_c: float | None
    power_kw: float | None


@dataclass(frozen=True)
class InjectionQuality:
    category: str
    inserted: int
    captured: int


@dataclass(frozen=True)
class QualityReportSummary:
    report_id: str
    window_start: datetime
    window_end: datetime
    injections: tuple[InjectionQuality, ...]


@dataclass(frozen=True)
class ProblematicRack:
    rack_id: str
    location: str
    alert_count: int
    hotspot_count: int
    heartbeat_count: int


@dataclass(frozen=True)
class DailyPuePoint:
    day: date
    pue: float
    facility_power_kw: float


@dataclass(frozen=True)
class WarehouseSummary:
    problematic_racks: tuple[ProblematicRack, ...] = ()
    daily_pue_trend: tuple[DailyPuePoint, ...] = ()


@dataclass(frozen=True)
class DashboardSnapshot:
    mode: Literal["DEMO", "LIVE"]
    generated_at: datetime
    one_minute: tuple[RackAggregate, ...]
    five_minute: tuple[RackAggregate, ...]
    hotspots: tuple[Hotspot, ...]
    missing_heartbeats: tuple[MissingHeartbeat, ...]
    pue_hourly: float | None
    pue_daily: float | None
    history: tuple[HistoricalPoint, ...]
    recent_hotspots: tuple[HotspotEvent, ...] = ()
    source_status: Literal["demo", "waiting", "connected", "unavailable"] = "demo"
    source_message: str | None = None
    source_last_received_at: datetime | None = None
    quality_report: QualityReportSummary | None = None
    quality_status: Literal["waiting", "connected", "unavailable"] = "waiting"
    quality_message: str | None = None
    problematic_racks: tuple[ProblematicRack, ...] = ()
    daily_pue_trend: tuple[DailyPuePoint, ...] = ()
    warehouse_status: Literal["waiting", "connected", "unavailable"] = "waiting"
    warehouse_message: str | None = None


def build_demo_snapshot(now: datetime | None = None) -> DashboardSnapshot:
    generated_at = now or datetime.now(timezone.utc)
    if generated_at.tzinfo is None or generated_at.utcoffset() is None:
        raise ValueError("The dashboard timestamp must include a timezone.")

    rack_values = (
        ("R01", 28.1, 34.0, 76.0, 4.8),
        ("R02", 24.7, 30.2, 52.0, 3.9),
        ("R03", 23.9, 29.0, 41.0, 3.4),
    )
    one_minute = tuple(
        RackAggregate(1, generated_at, rack_id, inlet, outlet, cpu, power)
        for rack_id, inlet, outlet, cpu, power in rack_values
    )
    five_minute = tuple(
        RackAggregate(
            5,
            generated_at,
            rack_id,
            inlet + (0.2 if rack_id == "R01" else 0),
            outlet + 0.3,
            cpu - 2,
            power - 0.1,
        )
        for rack_id, inlet, outlet, cpu, power in rack_values
    )

    history = tuple(
        HistoricalPoint(
            timestamp=generated_at - timedelta(hours=hour),
            rack_id=rack_id,
            cpu_pct=35.0 + ((hour * 7 + rack_index * 9) % 50),
            temperature_c=21.5 + ((hour * 3 + rack_index * 4) % 80) / 10,
            power_kw=2.2 + ((hour * 5 + rack_index * 7) % 60) / 10,
        )
        for hour in reversed(range(24))
        for rack_index, rack_id in enumerate(("R01", "R02", "R03"))
    )

    return DashboardSnapshot(
        mode="DEMO",
        generated_at=generated_at,
        one_minute=one_minute,
        five_minute=five_minute,
        hotspots=(Hotspot("R01", 5, 28.3, 27.0),),
        missing_heartbeats=(
            MissingHeartbeat(
                "srv-01",
                generated_at - timedelta(minutes=4),
                seconds_since_last_seen=240,
            ),
        ),
        pue_hourly=1.42,
        pue_daily=1.49,
        history=history,
    )
