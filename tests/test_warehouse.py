from datetime import date, datetime, timedelta, timezone

import pandas as pd

from src.warehouse import (
    load_star_schema,
    query_daily_pue_trend,
    query_most_problematic_racks,
)


def master_data():
    return {
        "racks": [
            {"rack_id": "RACK-01", "location": "Rack 01"},
            {"rack_id": "RACK-04", "location": "Rack 04"},
        ],
        "devices": [
            {
                "device_id": "SRV-R1-01",
                "device_type": "server",
                "rack_id": "RACK-01",
                "is_active": True,
            },
            {
                "device_id": "SRV-R4-01",
                "device_type": "server",
                "rack_id": "RACK-04",
                "is_active": True,
            },
            {
                "device_id": "PDU-R1",
                "device_type": "pdu",
                "rack_id": "RACK-01",
                "is_active": True,
            },
            {
                "device_id": "CRAC-RACK-01",
                "device_type": "crac",
                "rack_id": "RACK-01",
                "is_active": True,
            },
        ],
        "thresholds": [
            {
                "threshold_key": "rack_inlet_avg_5m_max",
                "threshold_value": 27.0,
            },
            {
                "threshold_key": "rack_delta_vs_average_max",
                "threshold_value": 5.0,
            },
            {
                "threshold_key": "heartbeat_timeout",
                "threshold_value": 120.0,
            },
        ],
    }


def telemetry(device_id, device_type, rack_id, timestamp, **values):
    return {
        "device_id": device_id,
        "device_type": device_type,
        "rack_id": rack_id,
        "event_time": pd.Timestamp(timestamp),
        "inlet_temp_c": values.get("inlet_temp_c"),
        "outlet_temp_c": values.get("outlet_temp_c"),
        "power_kw": values.get("power_kw"),
        "heartbeat_gap": values.get("heartbeat_gap", False),
        "heartbeat_gap_seconds": values.get("heartbeat_gap_seconds"),
    }


def sample_records():
    return pd.DataFrame(
        [
            telemetry(
                "SRV-R1-01",
                "server",
                "RACK-01",
                "2026-12-06T12:00:00Z",
                inlet_temp_c=28.0,
                outlet_temp_c=38.0,
            ),
            telemetry(
                "SRV-R1-01",
                "server",
                "RACK-01",
                "2026-12-06T12:04:00Z",
                inlet_temp_c=28.4,
                outlet_temp_c=38.4,
                heartbeat_gap=True,
                heartbeat_gap_seconds=180.0,
            ),
            telemetry(
                "SRV-R4-01",
                "server",
                "RACK-04",
                "2026-12-06T12:00:00Z",
                inlet_temp_c=24.0,
                outlet_temp_c=34.0,
            ),
            telemetry(
                "PDU-R1",
                "pdu",
                "RACK-01",
                "2026-12-06T12:00:00Z",
                power_kw=4.0,
            ),
            telemetry(
                "PDU-R1",
                "pdu",
                "RACK-01",
                "2026-12-06T12:30:00Z",
                power_kw=6.0,
            ),
            telemetry(
                "CRAC-RACK-01",
                "crac",
                "RACK-01",
                "2026-12-06T12:00:00Z",
                power_kw=18.0,
            ),
            telemetry(
                "CRAC-RACK-01",
                "crac",
                "RACK-01",
                "2026-12-06T12:30:00Z",
                power_kw=22.0,
            ),
        ]
    )


class RecordingCursor:
    def __init__(self, connection, dictionary=False):
        self.connection = connection
        self.dictionary = dictionary
        self.result = None
        self.executed = []
        self.closed = False

    def execute(self, query, parameters=None):
        self.executed.append((query, parameters))
        normalized_query = " ".join(query.split())
        if normalized_query.startswith("INSERT INTO dim_rack"):
            self.connection.rack_keys.setdefault(
                parameters[0], len(self.connection.rack_keys) + 1
            )
        elif normalized_query.startswith("SELECT rack_key"):
            self.result = (self.connection.rack_keys[parameters[0]],)
        elif normalized_query.startswith("INSERT INTO dim_device"):
            self.connection.device_keys.setdefault(
                parameters[0], len(self.connection.device_keys) + 1
            )
        elif normalized_query.startswith("SELECT device_key"):
            self.result = (self.connection.device_keys[parameters[0]],)
        elif normalized_query.startswith("INSERT INTO dim_time"):
            self.connection.time_keys.setdefault(
                parameters[0], len(self.connection.time_keys) + 1
            )
        elif normalized_query.startswith("SELECT time_key"):
            self.result = (self.connection.time_keys[parameters[0]],)
        elif normalized_query.startswith("INSERT INTO fact_pue"):
            self.connection.pue_facts.append(parameters)
        elif normalized_query.startswith("INSERT INTO fact_alert"):
            self.connection.alert_facts.append(parameters)
        elif normalized_query.startswith("SELECT r.rack_id"):
            self.result = self.connection.query_rows
        elif normalized_query.startswith("SELECT t.calendar_date"):
            self.result = self.connection.query_rows

    def fetchone(self):
        return self.result

    def fetchall(self):
        return self.result or []

    def close(self):
        self.closed = True


class RecordingConnection:
    def __init__(self):
        self.rack_keys = {}
        self.device_keys = {}
        self.time_keys = {}
        self.pue_facts = []
        self.alert_facts = []
        self.query_rows = []
        self.cursors = []
        self.committed = False
        self.rolled_back = False

    def cursor(self, dictionary=False):
        cursor = RecordingCursor(self, dictionary)
        self.cursors.append(cursor)
        return cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def test_load_builds_idempotent_hourly_daily_pue_and_traceable_alert_facts():
    connection = RecordingConnection()
    records = sample_records()

    load_star_schema(
        connection,
        records,
        master_data(),
        datetime(2026, 12, 6, tzinfo=timezone.utc),
        datetime(2026, 12, 7, tzinfo=timezone.utc),
    )

    assert connection.committed
    assert len(connection.rack_keys) == 2
    assert len(connection.device_keys) == 4
    assert {fact[1] for fact in connection.pue_facts} == {"hour", "day"}
    for fact in connection.pue_facts:
        assert fact[0] in connection.time_keys.values()
        assert fact[2:6] == (5.0, 20.0, 25.0, 5.0)
    assert {fact[4] for fact in connection.alert_facts} == {
        "hotspot_inlet",
        "heartbeat",
    }
    heartbeat = next(fact for fact in connection.alert_facts if fact[4] == "heartbeat")
    hotspot = next(fact for fact in connection.alert_facts if fact[4] == "hotspot_inlet")
    assert heartbeat[1] in connection.time_keys.values()
    assert heartbeat[2] == connection.device_keys["SRV-R1-01"]
    assert heartbeat[3] == connection.rack_keys["RACK-01"]
    assert hotspot[2] is None
    assert hotspot[3] == connection.rack_keys["RACK-01"]
    queries = [
        query
        for cursor in connection.cursors
        for query, _ in cursor.executed
    ]
    assert any("UNIQUE KEY uq_fact_pue_period_time" in query for query in queries)
    assert any("UNIQUE KEY uq_fact_alert_source_event" in query for query in queries)
    assert any(
        "FOREIGN KEY (time_key) REFERENCES dim_time" in query
        for query in queries
    )
    assert any(
        "FOREIGN KEY (device_key) REFERENCES dim_device" in query
        for query in queries
    )
    assert any(
        "FOREIGN KEY (rack_key) REFERENCES dim_rack" in query
        for query in queries
    )
    assert any("DELETE p FROM fact_pue" in query for query in queries)
    assert any("DELETE a FROM fact_alert" in query for query in queries)
    assert all(
        "ON DUPLICATE KEY UPDATE" in query
        for query in queries
        if "INSERT INTO fact_" in " ".join(query.split())
    )
    assert all(cursor.closed for cursor in connection.cursors)

    first_source_keys = [
        fact[0] for fact in connection.alert_facts
    ]
    load_star_schema(
        connection,
        records,
        master_data(),
        datetime(2026, 12, 6, tzinfo=timezone.utc),
        datetime(2026, 12, 7, tzinfo=timezone.utc),
    )

    second_source_keys = [
        fact[0] for fact in connection.alert_facts[len(first_source_keys) :]
    ]
    assert second_source_keys == first_source_keys


def test_warehouse_queries_use_requested_seven_day_window_and_daily_grain():
    connection = RecordingConnection()
    connection.query_rows = [{"rack_id": "RACK-01", "alert_count": 3}]
    as_of = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)

    racks = query_most_problematic_racks(connection, as_of=as_of)

    query, parameters = connection.cursors[-1].executed[-1]
    assert racks == connection.query_rows
    assert "fact_alert" in query
    assert "dim_time" in query
    assert "dim_rack" in query
    assert parameters == (
        (as_of - timedelta(days=7)).replace(tzinfo=None),
        as_of.replace(tzinfo=None),
    )

    connection.query_rows = [{"day": date(2026, 12, 6), "pue": 5.0}]
    trend = query_daily_pue_trend(
        connection,
        date(2026, 12, 1),
        date(2026, 12, 7),
    )

    trend_query, trend_parameters = connection.cursors[-1].executed[-1]
    assert trend == connection.query_rows
    assert "period_grain = 'day'" in trend_query
    assert trend_parameters == (date(2026, 12, 1), date(2026, 12, 7))
    assert all(cursor.closed for cursor in connection.cursors)


def test_loader_excludes_partial_pue_and_hotspot_buckets():
    connection = RecordingConnection()

    load_star_schema(
        connection,
        sample_records(),
        master_data(),
        datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
        datetime(2026, 12, 6, 12, 4, tzinfo=timezone.utc),
    )

    assert connection.pue_facts == []
    assert {fact[4] for fact in connection.alert_facts} == {"heartbeat"}


def test_loader_does_not_create_pue_when_an_active_power_meter_is_missing():
    connection = RecordingConnection()
    records = sample_records()
    records = records[records["device_type"] != "crac"]

    load_star_schema(
        connection,
        records,
        master_data(),
        datetime(2026, 12, 6, tzinfo=timezone.utc),
        datetime(2026, 12, 7, tzinfo=timezone.utc),
    )

    assert connection.pue_facts == []


def test_loader_uses_master_thresholds_for_hotspot_facts():
    connection = RecordingConnection()
    thresholds = master_data()["thresholds"]
    thresholds[0]["threshold_value"] = 29.0
    records = sample_records()

    load_star_schema(
        connection,
        records,
        {**master_data(), "thresholds": thresholds},
        datetime(2026, 12, 6, tzinfo=timezone.utc),
        datetime(2026, 12, 7, tzinfo=timezone.utc),
    )

    assert {fact[4] for fact in connection.alert_facts} == {"heartbeat"}
