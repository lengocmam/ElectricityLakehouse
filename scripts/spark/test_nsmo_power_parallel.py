"""Parallel NSMO Power requests must preserve report order and safe progress."""

import json
import sys
import threading
import time
import unittest
from datetime import date, timedelta
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, patch

if "psycopg" not in sys.modules:
    try:
        import psycopg  # noqa: F401
    except ImportError:
        _fake_psycopg = ModuleType("psycopg")
        _fake_psycopg.connect = MagicMock()
        sys.modules["psycopg"] = _fake_psycopg

from bronze import nsmo_power as mix


class ParallelPowerTests(unittest.TestCase):
    def _run_ingestion(self, failing_day=None, end_day="2024-06-24", run_mode="incremental"):
        lock = threading.Lock()
        active = 0
        peak = 0
        sessions = []
        raw = json.dumps({"success": True, "result": {"status": True, "data": [
            {"tenDuLieu": "Thủy điện", "congSuat": {"2024-06-15T00:30:00": 1.0}}]}})

        def make_session():
            session = MagicMock()
            session.__enter__.return_value = session
            sessions.append(session)
            return session

        def fetch(session, report_day):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                time.sleep(0.02)
                if report_day == failing_day:
                    raise RuntimeError("temporary API error")
                return SimpleNamespace(text=raw, url=f"https://example.test/{report_day}")
            finally:
                with lock:
                    active -= 1

        metrics = {"run_id": "batch", "records_read": 0, "records_written": 0}
        initial_wm = date(2024, 6, 14) if run_mode == "incremental" else None
        start_arg = "2024-06-15" if run_mode == "backfill" else None
        with patch.object(mix, "get_watermark", return_value=initial_wm),\
             patch.object(mix, "write_raw_bronze") as write_mock,\
             patch.object(mix, "create_spark_session", return_value=MagicMock()) as spark_mock,\
             patch.object(mix, "_create_nsmo_power_session", side_effect=make_session),\
             patch.object(mix, "_fetch_nsmo_power", side_effect=fetch):
            if failing_day:
                with self.assertRaisesRegex(RuntimeError, "temporary API error"):
                    mix._run_nsmo_power_ingestion(metrics, run_mode, start_arg, end_day)
            else:
                mix._run_nsmo_power_ingestion(metrics, run_mode, start_arg, end_day)
        return metrics, write_mock, spark_mock, peak, sessions

    def test_parallel_fetch_keeps_order_and_unique_keys(self):
        metrics, write, create_spark, peak, sessions = self._run_ingestion()
        self.assertEqual(len(sessions), 8)
        self.assertGreater(peak, 1)
        self.assertEqual(metrics["records_written"], 10)
        records = write.call_args.args[1]
        self.assertEqual([r["source_data_date"] for r in records],
                         [date(2024, 6, 15 + n).isoformat() for n in range(10)])
        self.assertEqual([r["bronze_key"] for r in records],
                         [f"batch_{n}" for n in range(1, 11)])
        self.assertEqual(write.call_args.args[4], date(2024, 6, 24))
        create_spark.assert_called_once()
        for session in sessions:
            session.__exit__.assert_called_once()

    def test_failed_middle_day_writes_later_days_and_advances_watermark(self):
        metrics, write, create_spark, peak, sessions = self._run_ingestion(date(2024, 6, 16))
        self.assertGreater(peak, 1)
        self.assertEqual(metrics["records_written"], 9)
        records = write.call_args.args[1]
        self.assertNotIn("2024-06-16", [r["source_data_date"] for r in records])
        self.assertEqual(records[-1]["source_data_date"], "2024-06-24")
        self.assertEqual(write.call_args.args[4], date(2024, 6, 24))
        create_spark.assert_called_once()
        for session in sessions:
            session.__exit__.assert_called_once()

    def test_two_write_batches_continue_keys_and_watermark(self):
        last = date(2024, 6, 15) + timedelta(days=129)
        metrics, write, create_spark, peak, _ = self._run_ingestion(
            date(2024, 6, 16), last.isoformat())
        self.assertEqual(write.call_count, 2)
        first, second = [call.args for call in write.call_args_list]
        self.assertEqual([len(first[1]), len(second[1])], [127, 2])
        self.assertEqual(first[1][-1]["bronze_key"], "batch_127")
        self.assertEqual(second[1][0]["bronze_key"], "batch_128")
        self.assertEqual(second[4], last)
        self.assertEqual(metrics["records_written"], 129)
        create_spark.assert_called_once()

    def test_backfill_does_not_update_watermark(self):
        metrics, write, create_spark, _, _ = self._run_ingestion(run_mode="backfill")
        self.assertEqual(metrics["records_written"], 10)
        self.assertIsNone(write.call_args.args[4])
        self.assertFalse(write.call_args.kwargs["update_watermark_after_write"])
        create_spark.assert_called_once()


if __name__ == "__main__":
    unittest.main()
