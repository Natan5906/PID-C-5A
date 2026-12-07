from unittest.mock import Mock

from src.demo import backfill_is_complete


def test_backfill_is_complete_requires_every_reported_telemetry_sample():
    telemetry = Mock()
    reports = Mock()
    reports.find.return_value = [
        {"cycle_number": 0, "published_messages": 22},
        {"cycle_number": 1, "published_messages": 21},
    ]
    telemetry.count_documents.return_value = 42

    complete = backfill_is_complete(
        telemetry,
        reports,
        run_id="backfill-v1",
        expected_cycles=2,
    )

    assert complete is False
    telemetry.count_documents.assert_called_once_with({"run_id": "backfill-v1"})
