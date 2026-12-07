from __future__ import annotations

import logging
import math
import os
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import mysql.connector
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from dashboard.data import (
    DashboardSnapshot,
    DailyPuePoint,
    InjectionQuality,
    ProblematicRack,
    QualityReportSummary,
    WarehouseSummary,
)
from dashboard.kafka_snapshot import KafkaSnapshotProvider
from src.warehouse import query_daily_pue_trend, query_most_problematic_racks


_LOGGER = logging.getLogger(__name__)


class LiveDashboardSnapshotProvider:
    def __init__(
        self,
        kafka_provider: Callable[[], DashboardSnapshot],
        quality_report_loader: Callable[[], QualityReportSummary | None],
        warehouse_summary_loader: Callable[[], WarehouseSummary],
    ) -> None:
        self._kafka_provider = kafka_provider
        self._quality_report_loader = quality_report_loader
        self._warehouse_summary_loader = warehouse_summary_loader

    @classmethod
    def from_environment(cls) -> "LiveDashboardSnapshotProvider":
        return cls(
            kafka_provider=KafkaSnapshotProvider.from_environment(),
            quality_report_loader=_load_latest_quality_report,
            warehouse_summary_loader=_load_warehouse_summary,
        )

    def __call__(self) -> DashboardSnapshot:
        snapshot = self._kafka_provider()
        try:
            quality_report = self._quality_report_loader()
        except (PyMongoError, OSError) as error:
            _LOGGER.warning("Dashboard could not read MongoDB quality reports", exc_info=True)
            quality_status = "unavailable"
            quality_message = f"MongoDB quality reports unavailable: {error}"
        else:
            quality_status = "connected" if quality_report is not None else "waiting"
            quality_message = (
                None
                if quality_report is not None
                else "Belum ada quality report ETL di MongoDB."
            )

        try:
            warehouse = self._warehouse_summary_loader()
        except (mysql.connector.Error, OSError) as error:
            _LOGGER.warning("Dashboard could not read warehouse summaries", exc_info=True)
            warehouse_status = "unavailable"
            warehouse_message = f"Warehouse unavailable: {error}"
            warehouse = WarehouseSummary()
        else:
            warehouse_status = "connected"
            warehouse_message = None

        return replace(
            snapshot,
            quality_report=quality_report,
            quality_status=quality_status,
            quality_message=quality_message,
            problematic_racks=warehouse.problematic_racks,
            daily_pue_trend=warehouse.daily_pue_trend,
            warehouse_status=warehouse_status,
            warehouse_message=warehouse_message,
        )


def _load_latest_quality_report() -> QualityReportSummary | None:
    client = MongoClient(
        host=os.getenv("MONGO_HOST", "mongodb"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.environ["MONGO_INITDB_ROOT_USERNAME"],
        password=os.environ["MONGO_INITDB_ROOT_PASSWORD"],
        authSource=os.getenv("MONGO_AUTH_SOURCE", "admin"),
        serverSelectionTimeoutMS=2000,
        connectTimeoutMS=2000,
    )
    try:
        report = client[os.getenv("MONGO_DATABASE", "pid_raw")][
            os.getenv("MONGO_QUALITY_REPORT_COLLECTION", "quality_reports")
        ].find_one({}, {"_id": 0}, sort=[("generated_at", -1)])
    finally:
        client.close()
    if report is None:
        return None
    if not isinstance(report, Mapping):
        raise ValueError("MongoDB quality report must be an object")

    injections = report.get("injections")
    if not isinstance(injections, Mapping):
        raise ValueError("MongoDB quality report is missing injection counts")
    expected_categories = (
        "counter_reset",
        "unit_inconsistent",
        "heartbeat_missing",
    )
    quality_rows = []
    for category in expected_categories:
        counts = injections.get(category)
        if not isinstance(counts, Mapping):
            raise ValueError(f"MongoDB quality report is missing {category} counts")
        inserted = _non_negative_integer(counts.get("inserted"), category)
        captured = _non_negative_integer(counts.get("captured"), category)
        quality_rows.append(InjectionQuality(category, inserted, captured))

    report_id = report.get("report_id")
    if not isinstance(report_id, str) or not report_id:
        raise ValueError("MongoDB quality report is missing report_id")
    return QualityReportSummary(
        report_id=report_id,
        window_start=_timestamp(report.get("window_start"), "window_start"),
        window_end=_timestamp(report.get("window_end"), "window_end"),
        injections=tuple(quality_rows),
    )


def _load_warehouse_summary() -> WarehouseSummary:
    connection = mysql.connector.connect(
        host=os.getenv("WAREHOUSE_HOST", "warehouse"),
        port=int(os.getenv("WAREHOUSE_PORT", "3306")),
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        database=os.getenv("WAREHOUSE_DATABASE", "pid_warehouse"),
        connection_timeout=2,
    )
    now = datetime.now(timezone.utc)
    try:
        problematic_rows = query_most_problematic_racks(
            connection,
            days=7,
            as_of=now,
        )
        pue_rows = query_daily_pue_trend(
            connection,
            now.date() - timedelta(days=6),
            now.date(),
        )
    finally:
        connection.close()

    problematic_racks = tuple(
        ProblematicRack(
            rack_id=str(row["rack_id"]),
            location=str(row["location"]),
            alert_count=_non_negative_integer(row.get("alert_count"), "alert_count"),
            hotspot_count=_non_negative_integer(
                row.get("hotspot_count"),
                "hotspot_count",
            ),
            heartbeat_count=_non_negative_integer(
                row.get("heartbeat_count"),
                "heartbeat_count",
            ),
        )
        for row in problematic_rows
    )
    daily_pue = tuple(
        DailyPuePoint(
            day=_date(row.get("day")),
            pue=_finite_number(row.get("pue"), "pue"),
            facility_power_kw=_finite_number(
                row.get("facility_power_kw"),
                "facility_power_kw",
            ),
        )
        for row in pue_rows
    )
    return WarehouseSummary(problematic_racks, daily_pue)


def _timestamp(value: object, field: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError(f"quality report {field} must be an ISO-8601 timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as error:
        raise ValueError(f"quality report {field} must be an ISO-8601 timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"quality report {field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _non_negative_integer(value: object, field: str) -> int:
    if isinstance(value, Decimal):
        if (
            not value.is_finite()
            or value < 0
            or value != value.to_integral_value()
        ):
            raise ValueError(f"{field} must be a non-negative integer")
        return int(value)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer")
    return value


def _finite_number(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a finite number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{field} must be a finite number")
    return result


def _date(value: object) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raise ValueError("warehouse PUE trend day must be a date")
