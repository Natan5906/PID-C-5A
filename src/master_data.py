from __future__ import annotations

import argparse
import os
from typing import Any

import mysql.connector
from mysql.connector.connection import MySQLConnection


DEFAULT_RACKS = tuple(
    (f"RACK-{rack_number:02d}", f"Data Center / Rack {rack_number:02d}")
    for rack_number in range(1, 5)
)

DEFAULT_DEVICES = tuple(
    (f"SRV-R{rack_number}-{server_number:02d}", "server", f"RACK-{rack_number:02d}")
    for rack_number in range(1, 5)
    for server_number in range(1, 5)
) + tuple(
    (f"PDU-R{rack_number}", "pdu", f"RACK-{rack_number:02d}")
    for rack_number in range(1, 5)
) + (
    ("CRAC-RACK-01", "crac", "RACK-01"),
    ("CRAC-RACK-04", "crac", "RACK-04"),
)

DEFAULT_THRESHOLDS = (
    (
        "rack_inlet_avg_5m_max",
        "rack",
        "inlet_temp_5m_avg",
        ">",
        27.0,
        "C",
        "Maximum 5-minute average rack inlet temperature",
    ),
    (
        "heartbeat_timeout",
        "device",
        "heartbeat_age",
        ">",
        120.0,
        "seconds",
        "Maximum device heartbeat age",
    ),
    (
        "rack_delta_vs_average_max",
        "rack",
        "outlet_minus_inlet_delta_vs_average",
        ">",
        5.0,
        "C",
        "Maximum rack temperature delta above the average of other racks",
    ),
)

SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS racks (
        rack_id VARCHAR(32) NOT NULL PRIMARY KEY,
        location VARCHAR(128) NOT NULL
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS devices (
        device_id VARCHAR(64) NOT NULL PRIMARY KEY,
        device_type VARCHAR(16) NOT NULL,
        rack_id VARCHAR(32) NOT NULL,
        is_active BOOLEAN NOT NULL DEFAULT TRUE,
        INDEX idx_devices_rack_id (rack_id),
        CONSTRAINT fk_devices_rack
            FOREIGN KEY (rack_id) REFERENCES racks (rack_id)
            ON UPDATE CASCADE ON DELETE RESTRICT
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS thresholds (
        threshold_key VARCHAR(64) NOT NULL PRIMARY KEY,
        scope VARCHAR(16) NOT NULL,
        metric VARCHAR(64) NOT NULL,
        comparison VARCHAR(8) NOT NULL,
        threshold_value DECIMAL(10, 3) NOT NULL,
        unit VARCHAR(16) NOT NULL,
        description VARCHAR(255) NOT NULL
    ) ENGINE=InnoDB
    """,
)


def initialize_master_data(connection: MySQLConnection) -> None:
    cursor = connection.cursor()
    try:
        for statement in SCHEMA_STATEMENTS:
            cursor.execute(statement)

        cursor.executemany(
            """
            INSERT INTO racks (rack_id, location) VALUES (%s, %s)
            AS incoming
            ON DUPLICATE KEY UPDATE rack_id = incoming.rack_id
            """,
            DEFAULT_RACKS,
        )
        cursor.executemany(
            """
            INSERT INTO devices (device_id, device_type, rack_id)
            VALUES (%s, %s, %s)
            AS incoming
            ON DUPLICATE KEY UPDATE device_id = incoming.device_id
            """,
            DEFAULT_DEVICES,
        )
        cursor.executemany(
            """
            INSERT INTO thresholds
                (threshold_key, scope, metric, comparison, threshold_value, unit, description)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            AS incoming
            ON DUPLICATE KEY UPDATE threshold_key = incoming.threshold_key
            """,
            DEFAULT_THRESHOLDS,
        )
        connection.commit()
    finally:
        cursor.close()


def read_master_data(connection: MySQLConnection) -> dict[str, list[dict[str, Any]]]:
    queries = {
        "devices": """
            SELECT device_id, device_type, rack_id, is_active
            FROM devices
            ORDER BY device_id
        """,
        "racks": """
            SELECT rack_id, location
            FROM racks
            ORDER BY rack_id
        """,
        "thresholds": """
            SELECT threshold_key, scope, metric, comparison, threshold_value, unit, description
            FROM thresholds
            ORDER BY threshold_key
        """,
    }
    cursor = connection.cursor(dictionary=True)
    try:
        result: dict[str, list[dict[str, Any]]] = {}
        for name, query in queries.items():
            cursor.execute(query)
            result[name] = cursor.fetchall()
        return result
    finally:
        cursor.close()


def connect_mysql() -> MySQLConnection:
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3307")),
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "pid_master"),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize MySQL device master data")
    parser.add_argument(
        "--initialize",
        action="store_true",
        help="create master tables and seed their default records",
    )
    args = parser.parse_args()
    if not args.initialize:
        parser.error("pass --initialize to create and seed master data")

    connection = connect_mysql()
    try:
        initialize_master_data(connection)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
