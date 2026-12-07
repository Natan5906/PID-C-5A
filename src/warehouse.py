from __future__ import annotations

import json
import math
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any

import pandas as pd

from src.spark_rules import hotspot_for_rack


WAREHOUSE_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS dim_time (
        time_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        utc_datetime DATETIME(6) NOT NULL,
        calendar_date DATE NOT NULL,
        year SMALLINT NOT NULL,
        quarter TINYINT NOT NULL,
        month TINYINT NOT NULL,
        day TINYINT NOT NULL,
        day_of_week TINYINT NOT NULL,
        hour TINYINT NOT NULL,
        minute TINYINT NOT NULL,
        UNIQUE KEY uq_dim_time_utc_datetime (utc_datetime)
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_rack (
        rack_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        rack_id VARCHAR(32) NOT NULL,
        location VARCHAR(128) NOT NULL,
        UNIQUE KEY uq_dim_rack_rack_id (rack_id)
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_device (
        device_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        device_id VARCHAR(64) NOT NULL,
        device_type VARCHAR(16) NOT NULL,
        is_active BOOLEAN NOT NULL,
        UNIQUE KEY uq_dim_device_device_id (device_id)
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_pue (
        pue_fact_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        time_key BIGINT UNSIGNED NOT NULL,
        period_grain VARCHAR(8) NOT NULL,
        it_power_kw DOUBLE NOT NULL,
        cooling_power_kw DOUBLE NOT NULL,
        facility_power_kw DOUBLE NOT NULL,
        pue DOUBLE NOT NULL,
        power_sample_count INT UNSIGNED NOT NULL,
        UNIQUE KEY uq_fact_pue_period_time (period_grain, time_key),
        INDEX idx_fact_pue_time_key (time_key),
        CONSTRAINT fk_fact_pue_time
            FOREIGN KEY (time_key) REFERENCES dim_time (time_key)
            ON UPDATE CASCADE ON DELETE RESTRICT
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_alert (
        alert_fact_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        source_event_key VARCHAR(255) NOT NULL,
        time_key BIGINT UNSIGNED NOT NULL,
        device_key BIGINT UNSIGNED NULL,
        rack_key BIGINT UNSIGNED NOT NULL,
        alert_type VARCHAR(32) NOT NULL,
        status VARCHAR(16) NOT NULL,
        observed_value DOUBLE NOT NULL,
        threshold_value DOUBLE NOT NULL,
        details JSON NOT NULL,
        UNIQUE KEY uq_fact_alert_source_event (source_event_key),
        INDEX idx_fact_alert_time_rack (time_key, rack_key),
        INDEX idx_fact_alert_type_time (alert_type, time_key),
        CONSTRAINT fk_fact_alert_time
            FOREIGN KEY (time_key) REFERENCES dim_time (time_key)
            ON UPDATE CASCADE ON DELETE RESTRICT,
        CONSTRAINT fk_fact_alert_device
            FOREIGN KEY (device_key) REFERENCES dim_device (device_key)
            ON UPDATE CASCADE ON DELETE RESTRICT,
        CONSTRAINT fk_fact_alert_rack
            FOREIGN KEY (rack_key) REFERENCES dim_rack (rack_key)
            ON UPDATE CASCADE ON DELETE RESTRICT
    ) ENGINE=InnoDB
    """,
)


def load_star_schema(
    connection: Any,
    records: pd.DataFrame,
    master_data: dict[str, list[dict[str, Any]]],
    window_start: datetime,
    window_end: datetime,
) -> None:
    """Idempotently load dimensions and derived facts from one ETL result."""
    start = _as_utc_datetime(window_start)
    end = _as_utc_datetime(window_end)
    if start > end:
        raise ValueError("window_start must not be after window_end")
    cursor = connection.cursor()
    try:
        for statement in WAREHOUSE_SCHEMA:
            cursor.execute(statement)

        rack_keys = _load_racks(cursor, master_data["racks"])
        device_keys = _load_devices(cursor, master_data["devices"])

        rows = records.to_dict(orient="records")
        pue_facts = _build_pue_facts(rows, master_data["devices"], start, end)
        alert_facts = _build_alert_facts(rows, master_data, start, end)

        mysql_start = start.replace(tzinfo=None)
        mysql_end = end.replace(tzinfo=None)
        cursor.execute(
            """
            DELETE p FROM fact_pue AS p
            JOIN dim_time AS t ON t.time_key = p.time_key
            WHERE t.utc_datetime >= %s AND t.utc_datetime <= %s
            """,
            (mysql_start, mysql_end),
        )
        cursor.execute(
            """
            DELETE a FROM fact_alert AS a
            JOIN dim_time AS t ON t.time_key = a.time_key
            WHERE t.utc_datetime >= %s AND t.utc_datetime <= %s
            """,
            (mysql_start, mysql_end),
        )

        for fact in pue_facts:
            time_key = _load_time(cursor, fact["period_start"])
            cursor.execute(
                """
                INSERT INTO fact_pue
                    (time_key, period_grain, it_power_kw, cooling_power_kw,
                     facility_power_kw, pue, power_sample_count)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    it_power_kw = VALUES(it_power_kw),
                    cooling_power_kw = VALUES(cooling_power_kw),
                    facility_power_kw = VALUES(facility_power_kw),
                    pue = VALUES(pue),
                    power_sample_count = VALUES(power_sample_count)
                """,
                (
                    time_key,
                    fact["period_grain"],
                    fact["it_power_kw"],
                    fact["cooling_power_kw"],
                    fact["facility_power_kw"],
                    fact["pue"],
                    fact["power_sample_count"],
                ),
            )

        for fact in alert_facts:
            time_key = _load_time(cursor, fact["event_time"])
            device_key = (
                device_keys[fact["device_id"]]
                if fact["device_id"] is not None
                else None
            )
            try:
                rack_key = rack_keys[fact["rack_id"]]
            except KeyError as error:
                raise ValueError(
                    f"alert references unknown rack_id {fact['rack_id']!r}"
                ) from error
            cursor.execute(
                """
                INSERT INTO fact_alert
                    (source_event_key, time_key, device_key, rack_key,
                     alert_type, status, observed_value, threshold_value, details)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    time_key = VALUES(time_key),
                    device_key = VALUES(device_key),
                    rack_key = VALUES(rack_key),
                    status = VALUES(status),
                    observed_value = VALUES(observed_value),
                    threshold_value = VALUES(threshold_value),
                    details = VALUES(details)
                """,
                (
                    fact["source_event_key"],
                    time_key,
                    device_key,
                    rack_key,
                    fact["alert_type"],
                    "observed",
                    fact["observed_value"],
                    fact["threshold_value"],
                    json.dumps(fact["details"], separators=(",", ":"), sort_keys=True),
                ),
            )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()


def _load_racks(cursor: Any, racks: list[dict[str, Any]]) -> dict[str, int]:
    rack_keys: dict[str, int] = {}
    for rack in racks:
        rack_id = rack["rack_id"]
        cursor.execute(
            """
            INSERT INTO dim_rack (rack_id, location)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE
                rack_key = LAST_INSERT_ID(rack_key),
                location = VALUES(location)
            """,
            (rack_id, rack["location"]),
        )
        cursor.execute("SELECT rack_key FROM dim_rack WHERE rack_id = %s", (rack_id,))
        row = cursor.fetchone()
        if row is None:
            raise RuntimeError(f"warehouse failed to resolve rack {rack_id!r}")
        rack_keys[rack_id] = int(row[0])
    return rack_keys


def _load_devices(
    cursor: Any,
    devices: list[dict[str, Any]],
) -> dict[str, int]:
    device_keys: dict[str, int] = {}
    for device in devices:
        device_id = device["device_id"]
        cursor.execute(
            """
            INSERT INTO dim_device (device_id, device_type, is_active)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
                device_key = LAST_INSERT_ID(device_key),
                device_type = VALUES(device_type),
                is_active = VALUES(is_active)
            """,
            (
                device_id,
                device["device_type"],
                bool(device.get("is_active", True)),
            ),
        )
        cursor.execute(
            "SELECT device_key FROM dim_device WHERE device_id = %s",
            (device_id,),
        )
        row = cursor.fetchone()
        if row is None:
            raise RuntimeError(f"warehouse failed to resolve device {device_id!r}")
        device_keys[device_id] = int(row[0])
    return device_keys


def _load_time(cursor: Any, value: Any) -> int:
    timestamp = _as_utc_datetime(value)
    mysql_timestamp = timestamp.replace(tzinfo=None)
    cursor.execute(
        """
        INSERT INTO dim_time
            (utc_datetime, calendar_date, year, quarter, month, day,
             day_of_week, hour, minute)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            time_key = LAST_INSERT_ID(time_key)
        """,
        (
            mysql_timestamp,
            timestamp.date(),
            timestamp.year,
            (timestamp.month - 1) // 3 + 1,
            timestamp.month,
            timestamp.day,
            (timestamp.weekday() + 1) % 7 + 1,
            timestamp.hour,
            timestamp.minute,
        ),
    )
    cursor.execute(
        "SELECT time_key FROM dim_time WHERE utc_datetime = %s",
        (mysql_timestamp,),
    )
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError(f"warehouse failed to resolve timestamp {timestamp!r}")
    return int(row[0])


def _build_pue_facts(
    rows: list[dict[str, Any]],
    devices: list[dict[str, Any]],
    window_start: datetime,
    window_end: datetime,
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    expected_devices = {
        device_type: {
            device["device_id"]
            for device in devices
            if device["device_type"].lower() == device_type
            and device.get("is_active", True)
        }
        for device_type in ("pdu", "crac")
    }
    if not all(expected_devices.values()):
        return facts

    for period_grain in ("hour", "day"):
        power_by_device: dict[tuple[datetime, str, str], list[float]] = defaultdict(list)
        for row in rows:
            device_type = str(row.get("device_type", "")).lower()
            if device_type not in {"pdu", "crac"}:
                continue
            power = _number(row.get("power_kw"))
            if power is None:
                continue
            period_start = _as_utc_datetime(row["event_time"]).replace(
                minute=0,
                second=0,
                microsecond=0,
            )
            if period_grain == "day":
                period_start = period_start.replace(hour=0)
            power_by_device[(period_start, str(row["device_id"]), device_type)].append(power)

        by_period: dict[datetime, dict[str, list[tuple[float, int]]]] = defaultdict(
            lambda: {"pdu": [], "crac": []}
        )
        observed_devices_by_period: dict[datetime, dict[str, set[str]]] = defaultdict(
            lambda: {"pdu": set(), "crac": set()}
        )
        for (period_start, device_id, device_type), values in power_by_device.items():
            by_period[period_start][device_type].append(
                (sum(values) / len(values), len(values))
            )
            observed_devices_by_period[period_start][device_type].add(device_id)

        for period_start, device_power in sorted(by_period.items()):
            period_end = period_start + (
                timedelta(hours=1) if period_grain == "hour" else timedelta(days=1)
            )
            if period_start < window_start or period_end > window_end:
                continue
            if not device_power["pdu"] or not device_power["crac"]:
                continue
            observed_devices = observed_devices_by_period[period_start]
            if any(
                not expected_devices[device_type].issubset(observed_devices[device_type])
                for device_type in ("pdu", "crac")
            ):
                continue
            it_power = sum(value for value, _ in device_power["pdu"])
            cooling_power = sum(value for value, _ in device_power["crac"])
            if it_power <= 0:
                continue
            facts.append(
                {
                    "period_start": period_start,
                    "period_grain": period_grain,
                    "it_power_kw": it_power,
                    "cooling_power_kw": cooling_power,
                    "facility_power_kw": it_power + cooling_power,
                    "pue": (it_power + cooling_power) / it_power,
                    "power_sample_count": sum(
                        count
                        for readings in device_power.values()
                        for _, count in readings
                    ),
                }
            )
    return facts


def _build_alert_facts(
    rows: list[dict[str, Any]],
    master_data: dict[str, list[dict[str, Any]]],
    window_start: datetime,
    window_end: datetime,
) -> list[dict[str, Any]]:
    device_by_id = {device["device_id"]: device for device in master_data["devices"]}
    threshold_values = {
        threshold["threshold_key"]: float(threshold["threshold_value"])
        for threshold in master_data["thresholds"]
    }
    facts: list[dict[str, Any]] = []
    temperature_by_window: dict[
        tuple[datetime, str], list[tuple[float, float]]
    ] = defaultdict(list)

    for row in rows:
        event_time = _as_utc_datetime(row["event_time"])
        if not window_start <= event_time <= window_end:
            continue
        if _is_true(row.get("heartbeat_gap")):
            device_id = str(row["device_id"])
            device = device_by_id.get(device_id)
            if device is None:
                raise ValueError(f"heartbeat alert references unknown device {device_id!r}")
            if device["rack_id"] != row["rack_id"]:
                raise ValueError(
                    f"heartbeat alert rack does not match master data for {device_id!r}"
                )
            observed = _number(row.get("heartbeat_gap_seconds"))
            if observed is None:
                raise ValueError(
                    f"heartbeat alert for {device_id!r} has no heartbeat gap duration"
                )
            if "heartbeat_timeout" not in threshold_values:
                raise ValueError("master data is missing the heartbeat_timeout threshold")
            source_key = f"heartbeat:{device_id}:{event_time.isoformat(timespec='microseconds')}"
            facts.append(
                {
                    "source_event_key": source_key,
                    "event_time": event_time,
                    "device_id": device_id,
                    "rack_id": device["rack_id"],
                    "alert_type": "heartbeat",
                    "observed_value": observed,
                    "threshold_value": threshold_values["heartbeat_timeout"],
                    "details": {"heartbeat_gap_seconds": observed},
                }
            )

        if str(row.get("device_type", "")).lower() != "server":
            continue
        inlet = _number(row.get("inlet_temp_c"))
        outlet = _number(row.get("outlet_temp_c"))
        if inlet is None or outlet is None:
            continue
        bucket_start = event_time.replace(
            minute=(event_time.minute // 5) * 5,
            second=0,
            microsecond=0,
        )
        temperature_by_window[(bucket_start, str(row["rack_id"]))].append((inlet, outlet))

    if temperature_by_window:
        required_thresholds = (
            "rack_inlet_avg_5m_max",
            "rack_delta_vs_average_max",
        )
        missing_thresholds = [key for key in required_thresholds if key not in threshold_values]
        if missing_thresholds:
            raise ValueError(
                "master data is missing hotspot thresholds: "
                + ", ".join(missing_thresholds)
            )
        inlet_threshold = threshold_values["rack_inlet_avg_5m_max"]
        delta_threshold = threshold_values["rack_delta_vs_average_max"]

        windows: dict[datetime, dict[str, list[tuple[float, float]]]] = defaultdict(dict)
        for (window_start, rack_id), values in temperature_by_window.items():
            windows[window_start][rack_id] = values

        for bucket_start, racks in sorted(windows.items()):
            if (
                bucket_start < window_start
                or bucket_start + timedelta(minutes=5) > window_end
            ):
                continue
            rack_metrics = {
                rack_id: (
                    sum(inlet for inlet, _ in readings) / len(readings),
                    sum(outlet - inlet for inlet, outlet in readings) / len(readings),
                )
                for rack_id, readings in racks.items()
            }
            rack_average_delta = sum(delta for _, delta in rack_metrics.values()) / len(
                rack_metrics
            )
            for rack_id, (inlet_average, delta) in rack_metrics.items():
                hotspot = hotspot_for_rack(
                    rack_id,
                    inlet_average,
                    delta,
                    rack_average_delta,
                    inlet_threshold_c=inlet_threshold,
                    delta_threshold_c=delta_threshold,
                )
                if "inlet_avg_above_27c" in hotspot["reasons"]:
                    facts.append(
                        {
                            "source_event_key": (
                                f"hotspot_inlet:{rack_id}:"
                                f"{bucket_start.isoformat(timespec='microseconds')}"
                            ),
                            "event_time": bucket_start,
                            "device_id": None,
                            "rack_id": rack_id,
                            "alert_type": "hotspot_inlet",
                            "observed_value": inlet_average,
                            "threshold_value": inlet_threshold,
                            "details": {
                                "inlet_avg_c": inlet_average,
                                "window_minutes": 5,
                                "sample_count": len(racks[rack_id]),
                            },
                        }
                    )
                if (
                    "outlet_inlet_delta_above_rack_average_by_5c"
                    in hotspot["reasons"]
                ):
                    delta_alert_threshold = rack_average_delta + delta_threshold
                    facts.append(
                        {
                            "source_event_key": (
                                f"hotspot_delta:{rack_id}:"
                                f"{bucket_start.isoformat(timespec='microseconds')}"
                            ),
                            "event_time": bucket_start,
                            "device_id": None,
                            "rack_id": rack_id,
                            "alert_type": "hotspot_delta",
                            "observed_value": delta,
                            "threshold_value": delta_alert_threshold,
                            "details": {
                                "outlet_minus_inlet_c": delta,
                                "rack_average_delta_c": rack_average_delta,
                                "window_minutes": 5,
                            },
                        }
                    )
    return facts


def query_most_problematic_racks(
    connection: Any,
    days: int = 7,
    as_of: datetime | None = None,
) -> list[dict[str, Any]]:
    if days <= 0:
        raise ValueError("days must be greater than zero")
    end = _as_utc_datetime(as_of or datetime.now(timezone.utc))
    start = end - timedelta(days=days)
    cursor = connection.cursor(dictionary=True)
    try:
        cursor.execute(
            """
            SELECT
                r.rack_id,
                r.location,
                COUNT(*) AS alert_count,
                SUM(
                    CASE
                        WHEN a.alert_type IN ('hotspot_inlet', 'hotspot_delta')
                        THEN 1 ELSE 0
                    END
                )
                    AS hotspot_count,
                SUM(CASE WHEN a.alert_type = 'heartbeat' THEN 1 ELSE 0 END)
                    AS heartbeat_count
            FROM fact_alert AS a
            JOIN dim_time AS t ON t.time_key = a.time_key
            JOIN dim_rack AS r ON r.rack_key = a.rack_key
            WHERE t.utc_datetime >= %s AND t.utc_datetime < %s
            GROUP BY r.rack_key, r.rack_id, r.location
            ORDER BY alert_count DESC, r.rack_id ASC
            """,
            (start.replace(tzinfo=None), end.replace(tzinfo=None)),
        )
        return list(cursor.fetchall())
    finally:
        cursor.close()


def query_daily_pue_trend(
    connection: Any,
    start_date: date,
    end_date: date,
) -> list[dict[str, Any]]:
    if start_date > end_date:
        raise ValueError("start_date must not be after end_date")
    cursor = connection.cursor(dictionary=True)
    try:
        cursor.execute(
            """
            SELECT
                t.calendar_date AS day,
                p.it_power_kw,
                p.cooling_power_kw,
                p.facility_power_kw,
                p.pue
            FROM fact_pue AS p
            JOIN dim_time AS t ON t.time_key = p.time_key
            WHERE p.period_grain = 'day'
              AND t.calendar_date BETWEEN %s AND %s
            ORDER BY t.calendar_date ASC
            """,
            (start_date, end_date),
        )
        return list(cursor.fetchall())
    finally:
        cursor.close()


def _as_utc_datetime(value: Any) -> datetime:
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    elif isinstance(value, str):
        timestamp = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            value = datetime.fromisoformat(timestamp)
        except ValueError as error:
            raise ValueError(f"invalid warehouse timestamp {value!r}") from error
    if not isinstance(value, datetime):
        raise TypeError(f"expected a datetime, got {type(value).__name__}")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("warehouse timestamps must be timezone-aware UTC")
    return value.astimezone(timezone.utc)


def _number(value: Any) -> float | None:
    if value is None or pd.isna(value):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def _is_true(value: Any) -> bool:
    return False if value is None or pd.isna(value) else bool(value)
