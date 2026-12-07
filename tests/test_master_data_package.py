from src.master_data import (
    DEFAULT_DEVICES,
    DEFAULT_RACKS,
    DEFAULT_THRESHOLDS,
    initialize_master_data,
    read_master_data,
)
from src.simulator import build_devices


class RecordingCursor:
    def __init__(self, results=None):
        self.results = results or {}
        self.executed = []
        self.batch_executed = []
        self.current_query = None
        self.closed = False

    def execute(self, query, parameters=None):
        self.current_query = query
        self.executed.append((query, parameters))

    def executemany(self, query, parameters):
        self.batch_executed.append((query, tuple(parameters)))

    def fetchall(self):
        for table_name, rows in self.results.items():
            if f"FROM {table_name}" in self.current_query:
                return rows
        return []

    def close(self):
        self.closed = True


class RecordingConnection:
    def __init__(self, results=None):
        self.cursor_instance = RecordingCursor(results)
        self.committed = False
        self.dictionary_cursor = False

    def cursor(self, dictionary=False):
        self.dictionary_cursor = dictionary
        return self.cursor_instance

    def commit(self):
        self.committed = True


def test_initialization_creates_and_seeds_all_reference_data_idempotently():
    connection = RecordingConnection()

    initialize_master_data(connection)

    assert connection.committed
    assert connection.cursor_instance.closed
    assert len(connection.cursor_instance.executed) == 3
    seed_batches = connection.cursor_instance.batch_executed
    assert len(seed_batches[0][1]) == len(DEFAULT_RACKS) == 4
    assert len(seed_batches[1][1]) == len(DEFAULT_DEVICES) == 22
    assert len(seed_batches[2][1]) == len(DEFAULT_THRESHOLDS) == 3
    assert sum(row[1] == "server" for row in seed_batches[1][1]) == 16
    assert sum(row[1] == "pdu" for row in seed_batches[1][1]) == 4
    assert sum(row[1] == "crac" for row in seed_batches[1][1]) == 2
    assert all("ON DUPLICATE KEY UPDATE" in query for query, _ in seed_batches)


def test_seeded_device_inventory_matches_the_simulator():
    simulator_devices = {
        (device.device_id, device.device_type, device.rack_id)
        for device in build_devices()
    }

    assert set(DEFAULT_DEVICES) == simulator_devices


def test_etl_can_read_devices_racks_and_thresholds_as_records():
    devices = [{"device_id": "SRV-R1-01", "rack_id": "RACK-01"}]
    racks = [{"rack_id": "RACK-01", "location": "Data Center / Rack 01"}]
    thresholds = [{"threshold_key": "heartbeat_timeout", "threshold_value": 120}]
    connection = RecordingConnection(
        {
            "devices": devices,
            "racks": racks,
            "thresholds": thresholds,
        }
    )

    result = read_master_data(connection)

    assert result == {
        "devices": devices,
        "racks": racks,
        "thresholds": thresholds,
    }
    assert connection.dictionary_cursor
    assert connection.cursor_instance.closed
    assert len(connection.cursor_instance.executed) == 3
