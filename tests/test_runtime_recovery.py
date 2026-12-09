from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
import tempfile
import unittest

from stormready_v3.api.app import _recover_orphaned_runtime_state, _sync_runtime_sequences
from stormready_v3.storage.db import Database


class RuntimeRecoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp_dir = tempfile.TemporaryDirectory()
        self.db = Database(db_path=Path(self._temp_dir.name) / "runtime_recovery.duckdb")
        self.db.initialize()
        self.db.execute(
            "INSERT INTO operators (operator_id, restaurant_name) VALUES (?, ?)",
            ["op1", "Test Bistro"],
        )

    def tearDown(self) -> None:
        self.db.close()
        self._temp_dir.cleanup()

    def test_startup_recovery_fails_orphaned_running_refresh_and_processing_queue_item(self) -> None:
        self.db.execute(
            """
            INSERT INTO forecast_refresh_runs (
                refresh_run_id, operator_id, refresh_reason, run_date, started_at,
                event_mode_active, source_summary_json, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                "refresh_op1_operator_requested_2026_05_01",
                "op1",
                "operator_requested",
                date(2026, 5, 1),
                datetime(2026, 5, 1, 4, 29),
                False,
                "{}",
                "running",
            ],
        )
        self.db.execute(
            """
            INSERT INTO refresh_request_queue (
                operator_id, requested_reason, requested_for_date, status, claimed_at, note
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                "op1",
                "operator_requested",
                date(2026, 5, 1),
                "processing",
                datetime(2026, 5, 1, 4, 29),
                "api_refresh::operator requested",
            ],
        )

        _recover_orphaned_runtime_state(self.db)

        refresh_row = self.db.fetchone(
            "SELECT status, completed_at FROM forecast_refresh_runs WHERE refresh_run_id = ?",
            ["refresh_op1_operator_requested_2026_05_01"],
        )
        queue_row = self.db.fetchone(
            "SELECT status, failed_at, failure_reason FROM refresh_request_queue WHERE operator_id = ?",
            ["op1"],
        )
        self.assertEqual(refresh_row[0], "failed")
        self.assertIsNotNone(refresh_row[1])
        self.assertEqual(queue_row[0], "failed")
        self.assertIsNotNone(queue_row[1])
        self.assertEqual(queue_row[2], "abandoned by previous backend process")

    def test_runtime_sequence_sync_advances_notification_sequence_past_existing_rows(self) -> None:
        self.db.execute(
            """
            INSERT INTO notification_events (
                notification_id, operator_id, service_date, service_window, notification_type,
                publish_reason, payload_json, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                30,
                "op1",
                date(2026, 5, 1),
                "dinner",
                "actuals_due",
                "missing_actuals",
                "{}",
                "pending",
            ],
        )

        _sync_runtime_sequences(self.db)
        self.db.execute(
            """
            INSERT INTO notification_events (
                operator_id, service_date, service_window, notification_type,
                publish_reason, payload_json, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                "op1",
                date(2026, 5, 2),
                "dinner",
                "service_plan_due",
                "week_ahead_plan",
                "{}",
                "pending",
            ],
        )

        row = self.db.fetchone(
            "SELECT MIN(notification_id), MAX(notification_id), COUNT(*) FROM notification_events"
        )
        self.assertEqual(row, (30, 31, 2))


if __name__ == "__main__":
    unittest.main()
